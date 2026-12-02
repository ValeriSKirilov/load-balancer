#include "lb/rate_limiter.hpp"

#include <cstdlib>
#include <iostream>
#include <mutex>
#include <unordered_map>

#include "lb/constants.hpp"
#include "lb/time_utils.hpp"

namespace {
struct RateLimitEntry {
  int request_count{0};
  long long window_start_ms{0};
};

std::unordered_map<std::string, RateLimitEntry> rate_limit_map;
std::mutex rate_limit_mutex;
long long last_cleanup_ms = 0;

int effective_limit() {
  static const int limit = [] {
    const char* env = std::getenv("LB_MAX_RPS");
    if (env == nullptr || *env == '\0') return MAX_REQUESTS_PER_SEC;
    char* end = nullptr;
    long value = std::strtol(env, &end, 10);
    if (*end != '\0' || value < 0 || value > 10000000) {
      std::cerr << "[WARNING] Ignoring invalid LB_MAX_RPS='" << env
                << "', using default " << MAX_REQUESTS_PER_SEC << ".\n";
      return MAX_REQUESTS_PER_SEC;
    }
    return static_cast<int>(value);
  }();
  return limit;
}

void purge_stale_entries(long long now) {
  for (auto it = rate_limit_map.begin(); it != rate_limit_map.end();) {
    if (now - it->second.window_start_ms >= RATE_LIMIT_ENTRY_TTL_MS) {
      it = rate_limit_map.erase(it);
    } else {
      ++it;
    }
  }
}
}  // namespace

int get_rate_limit() { return effective_limit(); }

bool is_rate_limited(const std::string& client_ip) {
  const int limit = effective_limit();
  if (limit == 0) return false;

  long long now = current_time_ms();
  std::lock_guard<std::mutex> lock(rate_limit_mutex);

  if (now - last_cleanup_ms >= RATE_LIMIT_ENTRY_TTL_MS) {
    purge_stale_entries(now);
    last_cleanup_ms = now;
  }

  auto it = rate_limit_map.find(client_ip);
  if (it == rate_limit_map.end()) {
    rate_limit_map.emplace(client_ip, RateLimitEntry{1, now});
    return false;
  }

  RateLimitEntry& entry = it->second;
  if (now - entry.window_start_ms >= RATE_LIMIT_WINDOW_MS) {
    entry.window_start_ms = now;
    entry.request_count = 1;
    return false;
  }

  entry.request_count++;
  if (entry.request_count > limit) {
    if (entry.request_count == limit + 1) {
      std::cerr << "[RATE LIMIT] IP " << client_ip << " exceeded " << limit
                << " req/s\n";
    }
    return true;
  }

  return false;
}
