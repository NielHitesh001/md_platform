#include "curl_s3_transport.hpp"

#include <cstdio>
#include <cstring>
#include <string_view>

int main(int argc, char** argv) {
    if (argc != 4 && argc != 5) {
        std::fprintf(stderr, "usage: test_curl_s3_transport ENDPOINT BUCKET KEY [REGION]\n");
        return 64;
    }

    md::archive::S3SinkConfig config{};
    const std::size_t endpoint_size = std::strlen(argv[1]);
    const char* region = argc == 5 ? argv[4] : "us-east-1";
    const std::size_t region_size = std::strlen(region);
    if (endpoint_size >= config.endpoint_url.size() || region_size >= config.region.size()) {
        return 64;
    }
    std::memcpy(config.endpoint_url.data(), argv[1], endpoint_size);
    std::memcpy(config.region.data(), region, region_size + 1);
    md::archive::CurlS3Transport transport(config);
    constexpr std::string_view payload = "market-data-curl-s3-verified-payload-v1";
    const auto status = transport.put_object(
        argv[2], argv[3], reinterpret_cast<const std::byte*>(payload.data()), payload.size());
    if (status == md::archive::PutObjectStatus::Ok) {
        std::puts("S3 object PUT and HEAD verification passed");
        return 0;
    }
    return status == md::archive::PutObjectStatus::TransientError ? 2 : 3;
}
