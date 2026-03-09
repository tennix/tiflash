// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <Storages/AzureBlob/ManagedIdentityTokenProvider.h>
#include <common/types.h>
#include <gtest/gtest.h>

#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPRequestHandler.h>
#include <Poco/Net/HTTPRequestHandlerFactory.h>
#include <Poco/Net/HTTPServer.h>
#include <Poco/Net/HTTPServerParams.h>
#include <Poco/Net/HTTPServerRequest.h>
#include <Poco/Net/HTTPServerResponse.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/URI.h>

#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace DB::Azure::tests
{

namespace
{
struct MockResponse
{
    String access_token;
    String expires_on;
};

struct RequestRecord
{
    String method;
    String metadata_header;
    std::unordered_map<String, String> query_parameters;
};

class MockIMDSState
{
public:
    void enqueueResponse(MockResponse response)
    {
        std::lock_guard lock(mutex);
        responses.emplace_back(std::move(response));
    }

    std::optional<MockResponse> onRequest(RequestRecord record)
    {
        std::lock_guard lock(mutex);
        ++request_count;
        last_request = std::move(record);

        if (next_response_index >= responses.size())
            return std::nullopt;

        return responses[next_response_index++];
    }

    size_t requestCount() const
    {
        std::lock_guard lock(mutex);
        return request_count;
    }

    std::optional<RequestRecord> lastRequest() const
    {
        std::lock_guard lock(mutex);
        return last_request;
    }

private:
    mutable std::mutex mutex;
    size_t request_count = 0;
    size_t next_response_index = 0;
    std::vector<MockResponse> responses;
    std::optional<RequestRecord> last_request;
};

class MockIMDSRequestHandler : public Poco::Net::HTTPRequestHandler
{
public:
    explicit MockIMDSRequestHandler(std::shared_ptr<MockIMDSState> state_)
        : state(std::move(state_))
    {}

    void handleRequest(Poco::Net::HTTPServerRequest & request, Poco::Net::HTTPServerResponse & response) override
    {
        RequestRecord record;
        record.method = request.getMethod();
        record.metadata_header = request.get("Metadata", "");

        Poco::URI uri(request.getURI());
        for (const auto & query_parameter : uri.getQueryParameters())
            record.query_parameters[query_parameter.first] = query_parameter.second;

        auto mock_response = state->onRequest(std::move(record));
        if (!mock_response.has_value())
        {
            response.setStatus(Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR);
            auto & out = response.send();
            out << R"({"error":"mock response queue is empty"})";
            return;
        }

        response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
        response.setContentType("application/json");
        auto & out = response.send();
        out << R"({"access_token":")" << mock_response->access_token << R"(","expires_on":")"
            << mock_response->expires_on << R"("})";
    }

private:
    std::shared_ptr<MockIMDSState> state;
};

class MockIMDSRequestHandlerFactory : public Poco::Net::HTTPRequestHandlerFactory
{
public:
    explicit MockIMDSRequestHandlerFactory(std::shared_ptr<MockIMDSState> state_)
        : state(std::move(state_))
    {}

    Poco::Net::HTTPRequestHandler * createRequestHandler(const Poco::Net::HTTPServerRequest &) override
    {
        return new MockIMDSRequestHandler(state);
    }

private:
    std::shared_ptr<MockIMDSState> state;
};

class MockIMDSServer
{
public:
    MockIMDSServer()
        : state(std::make_shared<MockIMDSState>())
        , socket(0)
    {
        Poco::Net::HTTPServerParams::Ptr params = new Poco::Net::HTTPServerParams;
        params->setMaxQueued(16);
        params->setMaxThreads(16);
        server = std::make_shared<Poco::Net::HTTPServer>(new MockIMDSRequestHandlerFactory(state), socket, params);
        server->start();
    }

    ~MockIMDSServer()
    {
        if (server)
            server->stopAll();
    }

    String endpoint() const
    {
        return "http://127.0.0.1:" + std::to_string(socket.address().port()) + "/metadata/identity/oauth2/token";
    }

    void enqueueResponse(const String & access_token, Int64 expires_on)
    {
        state->enqueueResponse(MockResponse{access_token, std::to_string(expires_on)});
    }

    size_t requestCount() const { return state->requestCount(); }

    std::optional<RequestRecord> lastRequest() const { return state->lastRequest(); }

private:
    std::shared_ptr<MockIMDSState> state;
    Poco::Net::ServerSocket socket;
    std::shared_ptr<Poco::Net::HTTPServer> server;
};

Int64 nowEpochSeconds()
{
    return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

} // namespace

TEST(IMDSTokenProviderTest, SendsMetadataHeaderAndCachesToken)
{
    MockIMDSServer server;
    server.enqueueResponse("token-1", nowEpochSeconds() + 3600);

    ManagedIdentityTokenProvider provider(server.endpoint());
    ASSERT_EQ(provider.getToken(), "token-1");
    ASSERT_EQ(provider.getToken(), "token-1");

    ASSERT_EQ(server.requestCount(), 1);
    auto request = server.lastRequest();
    ASSERT_TRUE(request.has_value());
    ASSERT_EQ(request->method, Poco::Net::HTTPRequest::HTTP_GET);
    ASSERT_EQ(request->metadata_header, "true");

    ASSERT_EQ(request->query_parameters.count("api-version"), 1);
    ASSERT_EQ(request->query_parameters.at("api-version"), "2018-02-01");
    ASSERT_EQ(request->query_parameters.count("resource"), 1);
    ASSERT_EQ(request->query_parameters.at("resource"), "https://storage.azure.com/");
}

TEST(IMDSTokenProviderTest, RefreshesWhenTokenExpiresSoon)
{
    MockIMDSServer server;
    server.enqueueResponse("token-near-expiry", nowEpochSeconds() + 300);
    server.enqueueResponse("token-refreshed", nowEpochSeconds() + 3600);

    ManagedIdentityTokenProvider provider(server.endpoint());
    ASSERT_EQ(provider.getToken(), "token-near-expiry");
    ASSERT_EQ(provider.getToken(), "token-refreshed");
    ASSERT_EQ(server.requestCount(), 2);
}

TEST(IMDSTokenProviderTest, ConcurrentCallersDoNotStampede)
{
    MockIMDSServer server;
    server.enqueueResponse("token-concurrent", nowEpochSeconds() + 3600);

    ManagedIdentityTokenProvider provider(server.endpoint());

    std::mutex cv_mutex;
    std::condition_variable cv;
    bool start = false;

    constexpr size_t thread_count = 16;
    std::vector<String> tokens(thread_count);
    std::vector<std::thread> threads;
    threads.reserve(thread_count);

    for (size_t i = 0; i < thread_count; ++i)
    {
        threads.emplace_back(
            [&provider, &tokens, &cv_mutex, &cv, &start, i]
            {
                std::unique_lock lock(cv_mutex);
                cv.wait(lock, [&start] { return start; });
                lock.unlock();

                tokens[i] = provider.getToken();
            });
    }

    {
        std::lock_guard lock(cv_mutex);
        start = true;
    }
    cv.notify_all();

    for (auto & thread : threads)
        thread.join();

    for (const auto & token : tokens)
        ASSERT_EQ(token, "token-concurrent");
    ASSERT_EQ(server.requestCount(), 1);
}

} // namespace DB::Azure::tests
