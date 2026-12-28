#include "websocket_protocol.h"
#include "board.h"
#include "system_info.h"
#include "application.h"
#include "settings.h"

#include <cstring>
#include <cJSON.h>
#include <esp_log.h>
#include <arpa/inet.h>
#include "assets/lang_config.h"

#define TAG "WS"
#define WEBSOCKET_TIMEOUT_MS 60000  // Increased to 60s for slow network/Ollama processing
#define WEBSOCKET_CONNECT_TIMEOUT_MS 60000  // Handshake timeout

WebsocketProtocol::WebsocketProtocol() {
    event_group_handle_ = xEventGroupCreate();
}

WebsocketProtocol::~WebsocketProtocol() {
    vEventGroupDelete(event_group_handle_);
}

bool WebsocketProtocol::Start() {
    // Only connect to server when audio channel is needed
    return true;
}

bool WebsocketProtocol::SendAudio(std::unique_ptr<AudioStreamPacket> packet) {
    if (websocket_ == nullptr || !websocket_->IsConnected()) {
        ESP_LOGW(TAG, "WebSocket not connected, cannot send audio");
        return false;
    }

    if (version_ == 2) {
        std::string serialized;
        serialized.resize(sizeof(BinaryProtocol2) + packet->payload.size());
        auto bp2 = (BinaryProtocol2*)serialized.data();
        bp2->version = htons(version_);
        bp2->type = 0;
        bp2->reserved = 0;
        bp2->timestamp = htonl(packet->timestamp);
        bp2->payload_size = htonl(packet->payload.size());
        memcpy(bp2->payload, packet->payload.data(), packet->payload.size());

        if (!websocket_->Send(serialized.data(), serialized.size(), true)) {
            ESP_LOGE(TAG, "Failed to send binary audio (v2)");
            return false;
        }
        return true;
    } else if (version_ == 3) {
        std::string serialized;
        serialized.resize(sizeof(BinaryProtocol3) + packet->payload.size());
        auto bp3 = (BinaryProtocol3*)serialized.data();
        bp3->type = 0;
        bp3->reserved = 0;
        bp3->payload_size = htons(packet->payload.size());
        memcpy(bp3->payload, packet->payload.data(), packet->payload.size());

        if (!websocket_->Send(serialized.data(), serialized.size(), true)) {
            ESP_LOGE(TAG, "Failed to send binary audio (v3)");
            return false;
        }
        return true;
    } else {
        if (!websocket_->Send(packet->payload.data(), packet->payload.size(), true)) {
            ESP_LOGE(TAG, "Failed to send audio payload");
            return false;
        }
        return true;
    }
}

bool WebsocketProtocol::SendText(const std::string& text) {
    if (websocket_ == nullptr || !websocket_->IsConnected()) {
        ESP_LOGW(TAG, "WebSocket not connected, cannot send text");
        return false;
    }

    if (!websocket_->Send(text)) {
        ESP_LOGE(TAG, "Failed to send text: %s", text.c_str());
        SetError(Lang::Strings::SERVER_ERROR);
        return false;
    }

    return true;
}

bool WebsocketProtocol::IsAudioChannelOpened() const {
    return websocket_ != nullptr && websocket_->IsConnected() && !error_occurred_ && !IsTimeout();
}

void WebsocketProtocol::CloseAudioChannel() {
    websocket_.reset();
}

bool WebsocketProtocol::OpenAudioChannel() {
    // --- Configuration for LOCAL SERVER ---
    Settings settings("websocket", false);

#ifdef CONFIG_USE_LOCAL_SERVER
    std::string url = CONFIG_LOCAL_SERVER_URL;
    std::string token = CONFIG_LOCAL_SERVER_TOKEN;
    version_ = CONFIG_LOCAL_SERVER_PROTOCOL_VERSION;
    if (version_ < 1 || version_ > 3) {
        ESP_LOGW(TAG, "Invalid local protocol version %d, fallback to v3", version_);
        version_ = 3;
    }
    ESP_LOGI(TAG, "Using Local Server: %s (v%d)", url.c_str(), version_);
#else
    std::string url = settings.GetString("url");
    std::string token = settings.GetString("token");
    int version = settings.GetInt("version");
    if (version != 0) {
        version_ = version;
    }
    ESP_LOGI(TAG, "Using Cloud Server: %s (v%d)", url.c_str(), version_);
#endif

    error_occurred_ = false;

    auto network = Board::GetInstance().GetNetwork();
    websocket_ = network->CreateWebSocket(1);
    if (websocket_ == nullptr) {
        ESP_LOGE(TAG, "Failed to create websocket");
        SetError(Lang::Strings::SERVER_NOT_CONNECTED);
        return false;
    }

    if (!token.empty()) {
        // If token doesn't have a space, add "Bearer " prefix
        if (token.find(" ") == std::string::npos) {
            token = "Bearer " + token;
        }
        websocket_->SetHeader("Authorization", token.c_str());
    }
    websocket_->SetHeader("Protocol-Version", std::to_string(version_).c_str());
    websocket_->SetHeader("Device-Id", SystemInfo::GetMacAddress().c_str());
    websocket_->SetHeader("Client-Id", Board::GetInstance().GetUuid().c_str());

    websocket_->OnData([this](const char* data, size_t len, bool binary) {
        // Critical: Buffer the data to handle fragmentation and protocol mixing
        buffer_.insert(buffer_.end(), (const uint8_t*)data, (const uint8_t*)data + len);

        while (!buffer_.empty()) {
            bool processed = false;
            
            // 1. Try to process as Binary Protocol 3
            // Header: [type:1, reserved:1, size:2] = 4 bytes.
            if (buffer_.size() >= sizeof(BinaryProtocol3)) {
                // Heuristic check: Type should be reasonable (0=Audio), Reserved should be 0
                // We check buffer_[0] directly to avoid casting/copying if it's garbage
                if (buffer_[0] <= 1 && buffer_[1] == 0x00) {
                    BinaryProtocol3 bp3;
                    memcpy(&bp3, buffer_.data(), sizeof(BinaryProtocol3));
                    uint16_t payload_size = ntohs(bp3.payload_size);
                    size_t packet_len = sizeof(BinaryProtocol3) + payload_size;
                    
                    if (buffer_.size() >= packet_len) {
                        // Full V3 packet received
                        // Extract payload
                        std::vector<uint8_t> payload(payload_size);
                        // Safe copy payload
                        if (payload_size > 0) {
                            memcpy(payload.data(), buffer_.data() + sizeof(BinaryProtocol3), payload_size);
                        }

                        on_incoming_audio_(std::make_unique<AudioStreamPacket>(AudioStreamPacket{
                            .sample_rate = server_sample_rate_,
                            .frame_duration = server_frame_duration_,
                            .timestamp = 0,
                            .payload = std::move(payload)
                        }));
                        
                        buffer_.erase(buffer_.begin(), buffer_.begin() + packet_len);
                        processed = true;
                        continue; // Try next packet
                    } else {
                        // Incomplete packet, wait for more data
                        break; 
                    }
                }
            }

            // 2. Fallback: Try to process as JSON (Text) or Handle Garbage
            // Check if buffer starts with known garbage logs "DEBUG" or "INFO"
            if (buffer_.size() >= 5 && (memcmp(buffer_.data(), "DEBUG", 5) == 0 || memcmp(buffer_.data(), "INFO", 4) == 0)) {
                 // Drop line until newline
                 auto it = std::find(buffer_.begin(), buffer_.end(), '\n');
                 if (it != buffer_.end()) {
                     buffer_.erase(buffer_.begin(), it + 1);
                     processed = true;
                     continue;
                 } else {
                     break; // Wait for newline
                 }
            }

            // Try parsing as JSON
            // We need null-terminated string. Copy buffer.
            std::string text((char*)buffer_.data(), buffer_.size());
            // Note: cJSON_Parse stops at the end of the JSON object. 
            // BUT it does NOT tell us where it stopped.
            // If we have "JSON""Binary", cJSON_Parse parses JSON and returns success.
            // We need to know how many bytes were consumed. 
            // cJSON_ParseWithOpts allows return_parse_end.
            const char* parse_end = nullptr;
            cJSON* root = cJSON_ParseWithOpts(text.c_str(), &parse_end, 0);
            
            if (root) {
                // Successful JSON parse
                auto type = cJSON_GetObjectItem(root, "type");
                if (type && cJSON_IsString(type)) {
                    if (strcmp(type->valuestring, "hello") == 0) {
                        ESP_LOGI(TAG, "Received server hello");
                        ParseServerHello(root);
                    } else if (strcmp(type->valuestring, "status") == 0) {
                         auto status = cJSON_GetObjectItem(root, "status");
                         if (cJSON_IsString(status)) {
                             ESP_LOGI(TAG, "Server status: %s", status->valuestring);
                         }
                    } else {
                        if (on_incoming_json_ != nullptr) {
                            on_incoming_json_(root);
                        }
                    }
                }
                cJSON_Delete(root);
                
                // Calculate consumed bytes
                if (parse_end) {
                    size_t consumed = parse_end - text.c_str();
                    // Consume extra whitespace/newlines if any?
                    // Safe to just erase consumed.
                    if (consumed > 0 && consumed <= buffer_.size()) {
                        buffer_.erase(buffer_.begin(), buffer_.begin() + consumed);
                    } else {
                        // Should not happen, clear all to be safe
                        buffer_.clear(); 
                    }
                } else {
                    buffer_.clear();
                }
                
                processed = true;
                // If buffer is not empty, loop will continue to process next part (Binary?)
                if (buffer_.empty()) break;
                else continue;
            } else {
                // Parsing failed.
                // Heuristic: If buffer doesn't start with '{' and doesn't look like Binary, drop it.
                if (buffer_.size() > 0 && buffer_[0] != '{') {
                    // Not JSON start, not Binary start -> Garbage
                    buffer_.erase(buffer_.begin());
                    processed = true;
                    continue;
                }
                
                // If starts with '{', assume incomplete JSON
                break;
            }
        }
        
        last_incoming_time_ = std::chrono::steady_clock::now();
    });

    websocket_->OnDisconnected([this]() {
        ESP_LOGI(TAG, "Websocket disconnected");
        if (on_audio_channel_closed_ != nullptr) {
            on_audio_channel_closed_();
        }
    });

    ESP_LOGI(TAG, "Connecting to websocket server: %s with version: %d", url.c_str(), version_);
    // Extra log for diagnostics (ESP side):
    ESP_LOGI(TAG, "WS headers: Authorization=%s, Protocol-Version=%s, Device-Id=%s, Client-Id=%s",
             (token.empty() ? "(none)" : token.c_str()),
             std::to_string(version_).c_str(),
             SystemInfo::GetMacAddress().c_str(),
             Board::GetInstance().GetUuid().c_str());

    if (!websocket_->Connect(url.c_str())) {
        ESP_LOGE(TAG, "Failed to connect to websocket server, error code=%d", websocket_->GetLastError());
        ESP_LOGE(TAG, "WebSocket connect failed. Common causes: server down/wrong port, network/firewall blocks, or URL host/IP not reachable from ESP.");
        SetError(Lang::Strings::SERVER_NOT_CONNECTED);
        return false;
    }

    // Send hello message to describe the client
    auto message = GetHelloMessage();
    if (!SendText(message)) {
        ESP_LOGE(TAG, "Failed to send client hello message");
        return false;
    }

    // Wait for server hello response (increased timeout from 10s to 30s for Ollama)
    EventBits_t bits = xEventGroupWaitBits(
        event_group_handle_,
        WEBSOCKET_PROTOCOL_SERVER_HELLO_EVENT,
        pdTRUE,  // Clear bits on exit
        pdFALSE, // Wait for any bit
        pdMS_TO_TICKS(WEBSOCKET_TIMEOUT_MS)
    );
    
    if (!(bits & WEBSOCKET_PROTOCOL_SERVER_HELLO_EVENT)) {
#ifdef CONFIG_USE_LOCAL_SERVER
#if CONFIG_LOCAL_SERVER_SKIP_HELLO_WAIT
        ESP_LOGW(TAG, "Server hello timeout, continue due to LOCAL_SERVER_SKIP_HELLO_WAIT");
        if (on_audio_channel_opened_ != nullptr) {
            on_audio_channel_opened_();
        }
        ESP_LOGI(TAG, "Audio channel opened in compatibility mode");
        return true;
#endif
#endif
        ESP_LOGE(TAG, "Failed to receive server hello within 30000 ms timeout");
        SetError(Lang::Strings::SERVER_TIMEOUT);
        return false;
    }

    if (on_audio_channel_opened_ != nullptr) {
        on_audio_channel_opened_();
    }

    ESP_LOGI(TAG, "Audio channel opened successfully");
    return true;
}

std::string WebsocketProtocol::GetHelloMessage() {
    // Create hello message with client capabilities
    cJSON* root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "type", "hello");
    cJSON_AddNumberToObject(root, "version", version_);
    
    cJSON* features = cJSON_CreateObject();
#if CONFIG_USE_SERVER_AEC
    cJSON_AddBoolToObject(features, "aec", true);
#endif
    cJSON_AddBoolToObject(features, "mcp", true);
    cJSON_AddItemToObject(root, "features", features);
    
    cJSON_AddStringToObject(root, "transport", "websocket");
    
    cJSON* audio_params = cJSON_CreateObject();
    cJSON_AddStringToObject(audio_params, "format", "opus");
    cJSON_AddNumberToObject(audio_params, "sample_rate", 16000);
    cJSON_AddNumberToObject(audio_params, "channels", 1);
    cJSON_AddNumberToObject(audio_params, "frame_duration", OPUS_FRAME_DURATION_MS);
    cJSON_AddItemToObject(root, "audio_params", audio_params);
    
    auto json_str = cJSON_PrintUnformatted(root);
    std::string message(json_str);
    cJSON_free(json_str);
    cJSON_Delete(root);
    
    return message;
}

void WebsocketProtocol::ParseServerHello(const cJSON* root) {
    if (root == nullptr) {
        ESP_LOGE(TAG, "ParseServerHello: root is nullptr");
        return;
    }

    auto transport = cJSON_GetObjectItem(root, "transport");
    if (transport != nullptr) {
        if (!cJSON_IsString(transport) || strcmp(transport->valuestring, "websocket") != 0) {
            ESP_LOGE(TAG, "Unsupported transport in server hello");
            return;
        }
    } else {
        ESP_LOGW(TAG, "Server hello has no transport field, continue for compatibility");
    }

    auto session_id = cJSON_GetObjectItem(root, "session_id");
    if (cJSON_IsString(session_id)) {
        session_id_ = session_id->valuestring;
        ESP_LOGI(TAG, "Session ID: %s", session_id_.c_str());
    }

    auto audio_params = cJSON_GetObjectItem(root, "audio_params");
    if (cJSON_IsObject(audio_params)) {
        auto sample_rate = cJSON_GetObjectItem(audio_params, "sample_rate");
        if (cJSON_IsNumber(sample_rate)) {
            server_sample_rate_ = sample_rate->valueint;
            ESP_LOGI(TAG, "Server sample rate: %d", server_sample_rate_);
        }
        
        auto frame_duration = cJSON_GetObjectItem(audio_params, "frame_duration");
        if (cJSON_IsNumber(frame_duration)) {
            server_frame_duration_ = frame_duration->valueint;
            ESP_LOGI(TAG, "Server frame duration: %d ms", server_frame_duration_);
        }
    }

    xEventGroupSetBits(event_group_handle_, WEBSOCKET_PROTOCOL_SERVER_HELLO_EVENT);
}