#pragma once

#include "s3_object_sink.hpp"

#include <curl/curl.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <mutex>
#include <string>
#include <string_view>

namespace md::archive {

class CurlS3Transport final : public IS3Transport {
public:
    explicit CurlS3Transport(S3SinkConfig config) noexcept : config_(config) {
        static std::once_flag curl_once;
        static CURLcode curl_init_result = CURLE_FAILED_INIT;
        std::call_once(curl_once, [] { curl_init_result = curl_global_init(CURL_GLOBAL_DEFAULT); });
        initialized_ = curl_init_result == CURLE_OK;
    }

    [[nodiscard]] static bool credentials_available() noexcept {
        const char* access_key = std::getenv("AWS_ACCESS_KEY_ID");
        const char* secret_key = std::getenv("AWS_SECRET_ACCESS_KEY");
        return access_key != nullptr && access_key[0] != '\0' && secret_key != nullptr &&
               secret_key[0] != '\0';
    }

    [[nodiscard]] PutObjectStatus put_object(const char* bucket,
                                              const char* key,
                                              const std::byte* data,
                                              std::size_t size_bytes) noexcept override {
        if (!initialized_ || bucket == nullptr || bucket[0] == '\0' || key == nullptr ||
            key[0] == '\0' || (data == nullptr && size_bytes != 0) ||
            static_cast<std::uintmax_t>(size_bytes) >
                static_cast<std::uintmax_t>(std::numeric_limits<curl_off_t>::max())) {
            return PutObjectStatus::PermanentError;
        }
        if (!credentials_available()) {
            std::fprintf(stderr,
                         "[ERROR] S3 archival enabled but AWS_ACCESS_KEY_ID and "
                         "AWS_SECRET_ACCESS_KEY are unavailable\n");
            return PutObjectStatus::PermanentError;
        }

        CURL* easy = curl_easy_init();
        if (easy == nullptr) return PutObjectStatus::TransientError;
        struct CurlCleanup {
            CURL* easy;
            ~CurlCleanup() { curl_easy_cleanup(easy); }
        } cleanup{easy};

        std::string url;
        if (!make_object_url(easy, bucket, key, url)) return PutObjectStatus::PermanentError;
        std::array<char, CURL_ERROR_SIZE> error_buffer{};
        const char* access_key = std::getenv("AWS_ACCESS_KEY_ID");
        const char* secret_key = std::getenv("AWS_SECRET_ACCESS_KEY");
        const char* session_token = std::getenv("AWS_SESSION_TOKEN");
        std::string sigv4 = "aws:amz:" + std::string(config_.region.data()) + ":s3";
        std::string token_header;
        curl_slist* headers = nullptr;
        if (session_token != nullptr && session_token[0] != '\0') {
            token_header = "x-amz-security-token: " + std::string(session_token);
            headers = curl_slist_append(headers, token_header.c_str());
            if (headers == nullptr) return PutObjectStatus::TransientError;
        }
        struct HeaderCleanup {
            curl_slist* headers;
            ~HeaderCleanup() { curl_slist_free_all(headers); }
        } header_cleanup{headers};

        ReadState body{data, size_bytes, 0};
        if (!configure_common(
                easy, url, sigv4, access_key, secret_key, headers, error_buffer.data())) {
            return PutObjectStatus::PermanentError;
        }
        (void)curl_easy_setopt(easy, CURLOPT_UPLOAD, 1L);
        (void)curl_easy_setopt(easy, CURLOPT_CUSTOMREQUEST, "PUT");
        (void)curl_easy_setopt(easy, CURLOPT_READFUNCTION, read_body);
        (void)curl_easy_setopt(easy, CURLOPT_READDATA, &body);
        (void)curl_easy_setopt(easy, CURLOPT_INFILESIZE_LARGE,
                               static_cast<curl_off_t>(size_bytes));
        const CURLcode put_result = curl_easy_perform(easy);
        long http_status = 0;
        (void)curl_easy_getinfo(easy, CURLINFO_RESPONSE_CODE, &http_status);
        if (put_result != CURLE_OK) {
            log_failure("PUT", put_result, http_status, error_buffer.data());
            return classify(put_result, http_status);
        }
        const PutObjectStatus put_status = classify(put_result, http_status);
        if (put_status != PutObjectStatus::Ok) {
            log_failure("PUT", put_result, http_status, error_buffer.data());
            return put_status;
        }

        // Verify the acknowledged object through S3 itself before reporting success.
        curl_easy_reset(easy);
        error_buffer.fill('\0');
        if (!configure_common(
                easy, url, sigv4, access_key, secret_key, headers, error_buffer.data())) {
            return PutObjectStatus::PermanentError;
        }
        (void)curl_easy_setopt(easy, CURLOPT_NOBODY, 1L);
        const CURLcode head_result = curl_easy_perform(easy);
        http_status = 0;
        (void)curl_easy_getinfo(easy, CURLINFO_RESPONSE_CODE, &http_status);
        if (head_result != CURLE_OK || classify(head_result, http_status) != PutObjectStatus::Ok) {
            log_failure("HEAD verification", head_result, http_status, error_buffer.data());
            return classify(head_result, http_status);
        }
        curl_off_t stored_size = -1;
        (void)curl_easy_getinfo(easy, CURLINFO_CONTENT_LENGTH_DOWNLOAD_T, &stored_size);
        if (stored_size < 0 || static_cast<std::uint64_t>(stored_size) != size_bytes) {
            std::fprintf(stderr,
                         "[ERROR] S3 HEAD verification size mismatch (expected=%zu actual=%lld)\n",
                         size_bytes,
                         static_cast<long long>(stored_size));
            return PutObjectStatus::PermanentError;
        }
        return PutObjectStatus::Ok;
    }

private:
    struct ReadState {
        const std::byte* data;
        std::size_t size;
        std::size_t offset;
    };

    static std::size_t read_body(char* buffer,
                                 std::size_t size,
                                 std::size_t count,
                                 void* user_data) noexcept {
        auto& state = *static_cast<ReadState*>(user_data);
        if (size != 0 && count > static_cast<std::size_t>(-1) / size) return CURL_READFUNC_ABORT;
        const std::size_t capacity = size * count;
        const std::size_t remaining = state.size - state.offset;
        const std::size_t bytes = remaining < capacity ? remaining : capacity;
        if (bytes > 0) std::memcpy(buffer, state.data + state.offset, bytes);
        state.offset += bytes;
        return bytes;
    }

    static std::size_t discard_body(char*, std::size_t size, std::size_t count, void*) noexcept {
        return size == 0 || count > static_cast<std::size_t>(-1) / size ? 0 : size * count;
    }

    bool configure_common(CURL* easy,
                          const std::string& url,
                          const std::string& sigv4,
                          const char* access_key,
                          const char* secret_key,
                          curl_slist* headers,
                          char* error_buffer) const noexcept {
        return curl_easy_setopt(easy, CURLOPT_URL, url.c_str()) == CURLE_OK &&
               curl_easy_setopt(easy, CURLOPT_AWS_SIGV4, sigv4.c_str()) == CURLE_OK &&
               curl_easy_setopt(easy, CURLOPT_USERNAME, access_key) == CURLE_OK &&
               curl_easy_setopt(easy, CURLOPT_PASSWORD, secret_key) == CURLE_OK &&
               curl_easy_setopt(easy, CURLOPT_HTTPHEADER, headers) == CURLE_OK &&
               curl_easy_setopt(easy, CURLOPT_ERRORBUFFER, error_buffer) == CURLE_OK &&
               curl_easy_setopt(easy, CURLOPT_CONNECTTIMEOUT_MS,
                                static_cast<long>(config_.connect_timeout_ms)) == CURLE_OK &&
               curl_easy_setopt(easy, CURLOPT_TIMEOUT_MS,
                                static_cast<long>(config_.request_timeout_ms)) == CURLE_OK &&
               curl_easy_setopt(easy, CURLOPT_NOSIGNAL, 1L) == CURLE_OK &&
               curl_easy_setopt(easy, CURLOPT_FOLLOWLOCATION, 0L) == CURLE_OK &&
               curl_easy_setopt(easy, CURLOPT_SSL_VERIFYPEER, 1L) == CURLE_OK &&
               curl_easy_setopt(easy, CURLOPT_SSL_VERIFYHOST, 2L) == CURLE_OK &&
               curl_easy_setopt(easy, CURLOPT_WRITEFUNCTION, discard_body) == CURLE_OK;
    }

    bool make_object_url(CURL* easy,
                         const char* bucket,
                         const char* key,
                         std::string& url) const {
        const std::string_view endpoint(config_.endpoint_url.data());
        if (!endpoint.empty() && !endpoint.starts_with("http://") &&
            !endpoint.starts_with("https://")) {
            return false;
        }
        if (!endpoint.empty() && (endpoint.find('@') != std::string_view::npos ||
                                   endpoint.find('?') != std::string_view::npos ||
                                   endpoint.find('#') != std::string_view::npos)) {
            return false;
        }
        if (endpoint.starts_with("http://") &&
            !endpoint.starts_with("http://127.0.0.1:") &&
            !endpoint.starts_with("http://localhost:") &&
            !endpoint.starts_with("http://[::1]:")) {
            return false;  // Plain HTTP is allowed only for local S3 test servers.
        }
        for (const char* p = bucket; *p != '\0'; ++p) {
            const bool valid = (*p >= 'a' && *p <= 'z') || (*p >= '0' && *p <= '9') ||
                               *p == '.' || *p == '-';
            if (!valid) return false;
        }
        std::string escaped_key;
        std::string_view remaining(key);
        while (true) {
            const std::size_t slash = remaining.find('/');
            const std::string_view part =
                slash == std::string_view::npos ? remaining : remaining.substr(0, slash);
            if (part.size() > static_cast<std::size_t>(INT_MAX)) return false;
            char* escaped = curl_easy_escape(easy, part.data(), static_cast<int>(part.size()));
            if (escaped == nullptr) return false;
            if (!escaped_key.empty() && escaped_key.back() != '/') escaped_key.push_back('/');
            escaped_key.append(escaped);
            curl_free(escaped);
            if (slash == std::string_view::npos) break;
            remaining.remove_prefix(slash + 1);
            if (remaining.empty()) escaped_key.push_back('/');
        }
        if (endpoint.empty()) {
            url = "https://s3." + std::string(config_.region.data()) + ".amazonaws.com/" +
                  bucket + "/" + escaped_key;
        } else {
            url.assign(endpoint);
            while (!url.empty() && url.back() == '/') url.pop_back();
            url += "/";
            url += bucket;
            url += "/";
            url += escaped_key;
        }
        return true;
    }

    static PutObjectStatus classify(CURLcode result, long http_status) noexcept {
        if (result == CURLE_OPERATION_TIMEDOUT || result == CURLE_COULDNT_RESOLVE_HOST ||
            result == CURLE_COULDNT_CONNECT || result == CURLE_SEND_ERROR ||
            result == CURLE_RECV_ERROR || result == CURLE_GOT_NOTHING) {
            return PutObjectStatus::TransientError;
        }
        if (result != CURLE_OK) return PutObjectStatus::PermanentError;
        if (http_status >= 200 && http_status < 300) return PutObjectStatus::Ok;
        if (http_status == 408 || http_status == 425 || http_status == 429 || http_status >= 500) {
            return PutObjectStatus::TransientError;
        }
        return PutObjectStatus::PermanentError;
    }

    static void log_failure(const char* operation,
                            CURLcode result,
                            long http_status,
                            const char* detail) noexcept {
        std::fprintf(stderr,
                     "[ERROR] S3 %s failed (curl=%d http=%ld detail=%s)\n",
                     operation,
                     static_cast<int>(result),
                     http_status,
                     detail != nullptr && detail[0] != '\0' ? detail : "none");
    }

    S3SinkConfig config_;
    bool initialized_{false};
};

}  // namespace md::archive
