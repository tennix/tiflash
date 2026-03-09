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

#include <Common/Exception.h>
#include <Poco/Exception.h>
#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/URI.h>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-parameter"
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#pragma GCC diagnostic pop

#include <chrono>
#include <ctime>
#include <iterator>

namespace DB::ErrorCodes
{
extern const int CANNOT_PARSE_TEXT;
extern const int NETWORK_ERROR;
} // namespace DB::ErrorCodes

namespace DB::Azure
{

namespace
{
constexpr auto token_refresh_grace_period = std::chrono::minutes(10);
}

ManagedIdentityTokenProvider::ManagedIdentityTokenProvider(String endpoint_, String api_version_, String resource_)
    : endpoint(std::move(endpoint_))
    , api_version(std::move(api_version_))
    , resource(std::move(resource_))
{}

String ManagedIdentityTokenProvider::getToken()
{
    return getTokenImpl(false);
}

String ManagedIdentityTokenProvider::forceRefreshToken()
{
    return getTokenImpl(true);
}

String ManagedIdentityTokenProvider::getTokenImpl(bool force_refresh)
{
    {
        std::lock_guard lock(mutex);
        if (!force_refresh && !shouldRefreshUnlocked())
            return cached_token;
    }

    std::lock_guard lock(mutex);
    if (!force_refresh && !shouldRefreshUnlocked())
        return cached_token;

    reloadTokenUnlocked();
    return cached_token;
}

bool ManagedIdentityTokenProvider::shouldRefreshUnlocked() const
{
    if (cached_token.empty())
        return true;

    return expires_at <= std::chrono::system_clock::now() + token_refresh_grace_period;
}

std::chrono::system_clock::time_point ManagedIdentityTokenProvider::parseExpiresOn(const String & expires_on)
{
    try
    {
        size_t parsed_chars = 0;
        auto epoch_seconds = std::stoll(expires_on, &parsed_chars);
        if (parsed_chars != expires_on.size())
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "expires_on contains non-numeric characters: '{}'", expires_on);
        if (epoch_seconds <= 0)
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "expires_on must be positive: '{}'", expires_on);

        return std::chrono::system_clock::from_time_t(static_cast<time_t>(epoch_seconds));
    }
    catch (const Exception &)
    {
        throw;
    }
    catch (const std::exception & e)
    {
        throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Failed to parse expires_on '{}' from IMDS response: {}", expires_on, e.what());
    }
}

void ManagedIdentityTokenProvider::reloadTokenUnlocked()
{
    try
    {
        Poco::URI uri(endpoint);
        uri.addQueryParameter("api-version", api_version);
        uri.addQueryParameter("resource", resource);

        Poco::Net::HTTPClientSession session(uri.getHost(), uri.getPort());
        String request_uri = uri.getPathEtc();
        if (request_uri.empty())
            request_uri = "/";

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, request_uri, Poco::Net::HTTPRequest::HTTP_1_1);
        request.set("Metadata", "true");

        session.sendRequest(request);

        Poco::Net::HTTPResponse response;
        auto & response_stream = session.receiveResponse(response);
        String response_body{std::istreambuf_iterator<char>(response_stream), std::istreambuf_iterator<char>()};
        if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
        {
            throw Exception(
                ErrorCodes::NETWORK_ERROR,
                "Failed to fetch token from IMDS, status={} reason='{}' body='{}'",
                static_cast<int>(response.getStatus()),
                response.getReason(),
                response_body);
        }

        Poco::JSON::Parser parser;
        Poco::Dynamic::Var result = parser.parse(response_body);
        const auto & obj = result.extract<Poco::JSON::Object::Ptr>();
        if (!obj->has("access_token") || !obj->has("expires_on"))
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Missing access_token or expires_on in IMDS response");

        auto new_token = obj->getValue<String>("access_token");
        auto expires_on = obj->get("expires_on").convert<String>();
        if (new_token.empty())
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "access_token in IMDS response is empty");

        cached_token = std::move(new_token);
        expires_at = parseExpiresOn(expires_on);
    }
    catch (const Exception &)
    {
        throw;
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::NETWORK_ERROR, "Failed to fetch token from IMDS: {}", e.displayText());
    }
}

} // namespace DB::Azure
