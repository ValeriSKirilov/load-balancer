#include "lb/client_handler.hpp"

#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>
#include <unordered_set>

#include "lb/algorithms.hpp"
#include "lb/constants.hpp"
#include "lb/http_response.hpp"
#include "lb/lua_engine.hpp"
#include "lb/metrics.hpp"
#include "lb/net_utils.hpp"
#include "lb/proxy.hpp"
#include "lb/rate_limiter.hpp"
#include "lb/string_utils.hpp"
#include "lb/time_utils.hpp"
#include "lb/waf.hpp"

namespace {
std::mutex live_mutex;
std::unordered_set<ClientContext*> live_clients;
}  // namespace

void register_client(ClientContext* ctx) {
  std::lock_guard<std::mutex> lock(live_mutex);
  live_clients.insert(ctx);
}

void destroy_client(ClientContext* ctx) {
  {
    std::lock_guard<std::mutex> lock(live_mutex);
    live_clients.erase(ctx);
  }
  close(ctx->client_fd);
  delete ctx;
}

void expire_stale_clients() {
  const long long now = current_time_ms();
  std::lock_guard<std::mutex> lock(live_mutex);
  for (ClientContext* ctx : live_clients) {
    if (ctx->in_worker.load() || ctx->expired.load()) continue;
    if (now - ctx->connected_at_ms <= REQUEST_HEADER_TIMEOUT_MS) continue;

    ctx->expired.store(true);
    std::cerr << "[SLOWLORIS BLOCKED] Client " << ctx->client_ip
              << " did not complete its request header in "
              << REQUEST_HEADER_TIMEOUT_MS << " ms.\n";

    const std::string response =
        HttpResponse{408,
                     "Request Timeout",
                     {},
                     "408 Request Timeout - incomplete request header\n"}
            .to_raw_string();
    send(ctx->client_fd, response.c_str(), response.size(),
         MSG_NOSIGNAL | MSG_DONTWAIT);
    record_blocked_attack();
    shutdown(ctx->client_fd, SHUT_RDWR);
  }
}

void destroy_all_clients() {
  std::unordered_set<ClientContext*> remaining;
  {
    std::lock_guard<std::mutex> lock(live_mutex);
    remaining.swap(live_clients);
  }
  for (ClientContext* ctx : remaining) {
    close(ctx->client_fd);
    delete ctx;
  }
}

size_t live_client_count() {
  std::lock_guard<std::mutex> lock(live_mutex);
  return live_clients.size();
}

namespace {

void send_response(ClientContext* ctx, const HttpResponse& response,
                   const char* what) {
  const std::string raw = response.to_raw_string();
  if (send(ctx->client_fd, raw.c_str(), raw.size(), MSG_NOSIGNAL) == -1) {
    std::cerr << "[ERROR] Failed to send " << what << " to client.\n";
  }
}

void respond_and_close(ClientContext* ctx, const HttpResponse& response,
                       const char* what) {
  send_response(ctx, response, what);
  destroy_client(ctx);
}

void update_latency_ewma(BackendServer& server, long long sample_us) {
  long long old_value = server.avg_latency_us.load(std::memory_order_relaxed);
  long long new_value;
  do {
    new_value =
        (old_value == 0) ? sample_us : (7 * old_value + 3 * sample_us) / 10;
    new_value = std::max(1LL, new_value);
  } while (!server.avg_latency_us.compare_exchange_weak(
      old_value, new_value, std::memory_order_relaxed));
}

LuaRequest parse_lua_request(const std::string& raw,
                             const std::string& client_ip) {
  LuaRequest req;
  req.client_ip = client_ip;

  const size_t header_end = raw.find("\r\n\r\n");
  const size_t limit =
      (header_end == std::string::npos) ? raw.size() : header_end;

  const size_t line_end = raw.find("\r\n");
  const size_t req_line_end =
      (line_end == std::string::npos || line_end > limit) ? limit : line_end;
  const std::string req_line = raw.substr(0, req_line_end);

  const size_t sp1 = req_line.find(' ');
  if (sp1 != std::string::npos) {
    req.method = req_line.substr(0, sp1);
    const size_t sp2 = req_line.find(' ', sp1 + 1);
    if (sp2 != std::string::npos) {
      req.path = req_line.substr(sp1 + 1, sp2 - sp1 - 1);
    } else {
      req.path = req_line.substr(sp1 + 1);
    }
  }

  if (line_end == std::string::npos || line_end >= limit) {
    return req;
  }

  size_t pos = line_end + 2;
  while (pos < limit) {
    size_t next = raw.find("\r\n", pos);
    if (next == std::string::npos || next > limit) {
      next = limit;
    }

    const std::string line = raw.substr(pos, next - pos);
    const size_t colon = line.find(':');
    if (colon != std::string::npos) {
      const std::string key = to_lower_copy(trim_ws(line.substr(0, colon)));
      const std::string val = trim_ws(line.substr(colon + 1));
      if (!key.empty()) {
        auto it = req.headers.find(key);
        if (it != req.headers.end()) {
          it->second += ", " + val;
        } else {
          req.headers.emplace(std::move(key), std::move(val));
        }
      }
    }

    pos = next + 2;
  }

  return req;
}

const char* reason_phrase_for_status(int status_code) {
  switch (status_code) {
    case 200:
      return "OK";
    case 201:
      return "Created";
    case 204:
      return "No Content";
    case 301:
      return "Moved Permanently";
    case 302:
      return "Found";
    case 400:
      return "Bad Request";
    case 401:
      return "Unauthorized";
    case 403:
      return "Forbidden";
    case 404:
      return "Not Found";
    case 405:
      return "Method Not Allowed";
    case 408:
      return "Request Timeout";
    case 413:
      return "Payload Too Large";
    case 429:
      return "Too Many Requests";
    case 500:
      return "Internal Server Error";
    case 502:
      return "Bad Gateway";
    case 503:
      return "Service Unavailable";
    default:
      return "Response";
  }
}

}  // namespace

void handle_client(ClientContext* ctx, std::vector<BackendServer>& servers,
                   RouterFunc selected_router_func, int epoll_fd) {
  (void)selected_router_func;
  char buffer[4096];
  bool oversized = false;

  while (true) {
    const size_t room = MAX_REQUEST_BYTES + 1 - ctx->request_buffer.size();
    ssize_t bytes_read =
        recv(ctx->client_fd, buffer, std::min(sizeof(buffer), room), 0);

    if (bytes_read > 0) {
      ctx->request_buffer.append(buffer, static_cast<size_t>(bytes_read));
      if (ctx->request_buffer.size() > MAX_REQUEST_BYTES) {
        oversized = true;
        break;
      }
      continue;
    }

    if (bytes_read == 0) {
      destroy_client(ctx);
      return;
    }

    if (errno == EINTR) {
      continue;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      break;
    }

    std::cerr << "[ERROR] Failed to receive data from client.\n";
    destroy_client(ctx);
    return;
  }

  bool is_request_complete =
      ctx->request_buffer.find("\r\n\r\n") != std::string::npos;

  if (oversized) {
    std::cerr << "[OVERSIZE BLOCKED] Client " << ctx->client_ip
              << " sent more than " << MAX_REQUEST_BYTES << " bytes.\n";
    HttpResponse response =
        is_request_complete
            ? HttpResponse{413,
                           "Payload Too Large",
                           {},
                           "413 Payload Too Large\n"}
            : HttpResponse{431,
                           "Request Header Fields Too Large",
                           {},
                           "431 Request Header Fields Too Large\n"};
    record_blocked_attack();
    respond_and_close(ctx, response, "oversize rejection");
    return;
  }

  if (!is_request_complete) {
    if (current_time_ms() - ctx->connected_at_ms > REQUEST_HEADER_TIMEOUT_MS) {
      std::cerr << "[SLOWLORIS BLOCKED] Client " << ctx->client_ip
                << " exceeded the request time limit.\n";
      record_blocked_attack();
      respond_and_close(
          ctx,
          HttpResponse{408,
                       "Request Timeout",
                       {},
                       "408 Request Timeout - incomplete request header\n"},
          "408 response");
      return;
    }

    struct epoll_event ev {};
    ev.events = EPOLLIN | EPOLLET | EPOLLONESHOT;
    ev.data.ptr = ctx;
    ctx->in_worker.store(false);
    if (epoll_ctl(epoll_fd, EPOLL_CTL_MOD, ctx->client_fd, &ev) == -1) {
      std::cerr << "[ERROR] Failed to modify client socket in epoll.\n";
      destroy_client(ctx);
    }
    return;
  }

  if (set_blocking(ctx->client_fd) == false) {
    std::cerr << "[ERROR] Failed to set client socket to blocking.\n";
    destroy_client(ctx);
    return;
  }

  timeval send_timeout{};
  send_timeout.tv_sec = CLIENT_SEND_TIMEOUT_S;
  setsockopt(ctx->client_fd, SOL_SOCKET, SO_SNDTIMEO, &send_timeout,
             sizeof(send_timeout));

  if (ctx->request_buffer.rfind("GET /lb-config?algo=", 0) == 0) {
    const size_t start = 20;
    size_t end = ctx->request_buffer.find_first_of(" &\r\n", start);
    if (end == std::string::npos) end = ctx->request_buffer.size();
    std::string new_algo = ctx->request_buffer.substr(start, end - start);

    if (set_active_algorithm(new_algo)) {
      std::cerr << "[CONFIG] Switched active algorithm to: " << new_algo
                << "\n";
      respond_and_close(
          ctx,
          HttpResponse{200,
                       "OK",
                       {{"Content-Type", "application/json"},
                        {"Access-Control-Allow-Origin", "*"}},
                       "{\"status\":\"ok\",\"active_algorithm\":\"" +
                           get_active_algorithm_name() + "\"}\n"},
          "config change response");
    } else {
      respond_and_close(ctx,
                        HttpResponse{400,
                                     "Bad Request",
                                     {{"Content-Type", "application/json"},
                                      {"Access-Control-Allow-Origin", "*"}},
                                     "{\"error\":\"Invalid algorithm\"}\n"},
                        "invalid algorithm response");
    }
    return;
  }

  if (ctx->request_buffer.rfind("GET /dashboard", 0) == 0) {
    std::ifstream file("dashboard/index.html");
    if (!file.is_open()) {
      std::cerr << "[ERROR] Failed to open dashboard/index.html\n";
      respond_and_close(
          ctx,
          HttpResponse{
              500, "Internal Server Error", {}, "Internal Server Error"},
          "500 response");
      return;
    }

    std::ostringstream ss;
    ss << file.rdbuf();
    respond_and_close(
        ctx,
        HttpResponse{200,
                     "OK",
                     {{"Content-Type", "text/html; charset=utf-8"}},
                     ss.str()},
        "dashboard");
    return;
  }

  if (ctx->request_buffer.rfind("GET /lb-metrics", 0) == 0) {
    respond_and_close(ctx,
                      HttpResponse{200,
                                   "OK",
                                   {{"Content-Type", "application/json"},
                                    {"Access-Control-Allow-Origin", "*"}},
                                   build_metrics_json(servers)},
                      "metrics response");
    return;
  }

  if (ctx->request_buffer.rfind("OPTIONS ", 0) == 0) {
    respond_and_close(ctx,
                      HttpResponse{204,
                                   "No Content",
                                   {{"Access-Control-Allow-Origin", "*"},
                                    {"Access-Control-Allow-Methods",
                                     "GET, POST, PUT, DELETE, OPTIONS"},
                                    {"Access-Control-Allow-Headers", "*"}},
                                   ""},
                      "CORS preflight");
    return;
  }

  if (is_rate_limited(ctx->client_ip)) {
    record_blocked_attack();
    respond_and_close(
        ctx,
        HttpResponse{429,
                     "Too Many Requests",
                     {{"Access-Control-Allow-Origin", "*"}},
                     "429 Too Many Requests - Rate Limit Exceeded\n"},
        "429 response");
    return;
  }

  if (inspect_request(ctx->request_buffer)) {
    record_blocked_attack();
    respond_and_close(
        ctx,
        HttpResponse{403,
                     "Forbidden",
                     {{"Access-Control-Allow-Origin", "*"}},
                     "403 Forbidden - Malicious Request Detected\n"},
        "403 response");
    return;
  }

  const bool need_lua_req = lua_has_on_request() || lua_has_on_response() ||
                            is_active_algorithm_lua();

  LuaRequest lua_req;
  int pinned_backend = -1;

  if (need_lua_req) {
    lua_req = parse_lua_request(ctx->request_buffer, ctx->client_ip);
  }

  if (lua_has_on_request()) {
    LuaRequestDecision decision = run_lua_on_request(lua_req);
    if (decision.action == LuaAction::BLOCK) {
      if (decision.status_code >= 400) {
        record_blocked_attack();
      }
      respond_and_close(
          ctx,
          HttpResponse{decision.status_code,
                       reason_phrase_for_status(decision.status_code),
                       {{"Access-Control-Allow-Origin", "*"}},
                       decision.body},
          "lua on_request block");
      return;
    }
    if (decision.action == LuaAction::ROUTE) {
      pinned_backend = decision.backend_idx;
    }
  }

  bool forwarded_successfuly = false;
  const size_t max_retries = servers.size();

  for (size_t attempts = 0; attempts < max_retries; ++attempts) {
    int backend_idx = -1;
    if (attempts == 0 && pinned_backend >= 0 &&
        static_cast<size_t>(pinned_backend) < servers.size() &&
        servers[static_cast<size_t>(pinned_backend)].is_healthy.load(
            std::memory_order_relaxed)) {
      backend_idx = pinned_backend;
    } else {
      backend_idx = route_with_active_algorithm(
          servers, ctx->client_ip, need_lua_req ? &lua_req : nullptr);
    }

    if (backend_idx == -1) {
      break;
    }

    servers[backend_idx].active_connections.fetch_add(
        1, std::memory_order_relaxed);

    const long long start_us = current_time_us();
    bool ok = forward_to_backend(ctx->client_fd, ctx->request_buffer,
                                 servers[backend_idx], backend_idx,
                                 need_lua_req ? &lua_req : nullptr);
    const long long end_us = current_time_us();

    servers[backend_idx].active_connections.fetch_sub(
        1, std::memory_order_relaxed);

    if (ok) {
      update_latency_ewma(servers[backend_idx], end_us - start_us);
      forwarded_successfuly = true;
      break;
    }
  }

  if (!forwarded_successfuly) {
    std::cerr << "[ERROR] Failed to forward request to backend server after "
                 "multiple attempts.\n";
    send_response(
        ctx,
        HttpResponse{503, "Service Unavailable", {}, "Service Unavailable"},
        "503 response");
  }

  destroy_client(ctx);
}