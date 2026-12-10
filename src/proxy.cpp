#include "lb/proxy.hpp"

#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cctype>
#include <cerrno>
#include <iostream>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "lb/constants.hpp"
#include "lb/lua_engine.hpp"
#include "lb/string_utils.hpp"

namespace {

constexpr size_t MAX_RESPONSE_HEADER_BYTES = 65536;

bool send_all(int fd, const char* data, size_t len) {
  size_t total = 0;
  while (total < len) {
    ssize_t n = send(fd, data + total, len - total, MSG_NOSIGNAL);
    if (n < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    if (n == 0) {
      return false;
    }
    total += static_cast<size_t>(n);
  }
  return true;
}

int parse_status_code(const std::string& status_line) {
  if (status_line.size() < 12 || status_line.compare(0, 5, "HTTP/") != 0) {
    return 0;
  }
  const size_t space = status_line.find(' ');
  if (space == std::string::npos || space + 4 > status_line.size()) {
    return 0;
  }
  int code = 0;
  for (size_t i = space + 1; i < space + 4; ++i) {
    if (status_line[i] < '0' || status_line[i] > '9') {
      return 0;
    }
    code = code * 10 + (status_line[i] - '0');
  }
  return code;
}

std::string apply_response_mutations(const std::string& raw_head,
                                     int backend_idx,
                                     const LuaRequest& lua_req) {
  LuaResponse res;
  res.backend_idx = backend_idx;

  const size_t first_crlf = raw_head.find("\r\n");
  const std::string status_line = (first_crlf == std::string::npos)
                                      ? raw_head
                                      : raw_head.substr(0, first_crlf);
  res.status_code = parse_status_code(status_line);

  std::vector<std::pair<std::string, std::string>> headers;
  if (first_crlf != std::string::npos) {
    size_t pos = first_crlf + 2;
    while (pos < raw_head.size()) {
      size_t next = raw_head.find("\r\n", pos);
      if (next == std::string::npos) {
        next = raw_head.size();
      }

      const std::string line = raw_head.substr(pos, next - pos);
      const size_t colon = line.find(':');
      if (colon != std::string::npos) {
        std::string orig_key = trim_ws(line.substr(0, colon));
        std::string val = trim_ws(line.substr(colon + 1));
        if (!orig_key.empty()) {
          std::string lower_key = to_lower_copy(orig_key);
          auto it = res.headers.find(lower_key);
          if (it != res.headers.end()) {
            it->second += ", " + val;
          } else {
            res.headers.emplace(std::move(lower_key), val);
          }
          headers.emplace_back(std::move(orig_key), std::move(val));
        }
      }

      pos = next + 2;
    }
  }

  const LuaResponseMutation mutation = run_lua_on_response(lua_req, res);
  if (mutation.set_headers.empty() && mutation.remove_headers.empty()) {
    return raw_head + "\r\n\r\n";
  }

  std::unordered_set<std::string> removed_keys;
  for (const auto& name : mutation.remove_headers) {
    const std::string clean = trim_ws(name);
    if (!clean.empty()) {
      removed_keys.insert(to_lower_copy(clean));
    }
  }

  std::unordered_set<std::string> drop_keys = removed_keys;
  for (const auto& [name, _] : mutation.set_headers) {
    const std::string clean = trim_ws(name);
    if (!clean.empty()) {
      drop_keys.insert(to_lower_copy(clean));
    }
  }

  std::vector<std::pair<std::string, std::string>> final_sets;
  for (const auto& [name, val] : mutation.set_headers) {
    const std::string clean_name = trim_ws(name);
    if (clean_name.empty()) {
      continue;
    }

    const std::string lower = to_lower_copy(clean_name);
    if (removed_keys.count(lower) != 0) {
      continue;
    }

    bool updated = false;
    for (auto& existing : final_sets) {
      if (to_lower_copy(existing.first) == lower) {
        existing.first = clean_name;
        existing.second = val;
        updated = true;
        break;
      }
    }
    if (!updated) {
      final_sets.emplace_back(clean_name, val);
    }
  }

  const bool lua_touched_expose =
      drop_keys.count("access-control-expose-headers") != 0;

  if (!lua_touched_expose && !final_sets.empty()) {
    std::string existing_expose;
    for (const auto& [orig_key, val] : headers) {
      if (to_lower_copy(orig_key) == "access-control-expose-headers") {
        if (!existing_expose.empty()) existing_expose += ", ";
        existing_expose += val;
      }
    }

    if (!existing_expose.empty()) {
      std::string merged = existing_expose;
      for (const auto& [name, val] : final_sets) {
        if (to_lower_copy(name) == "access-control-allow-origin") continue;
        merged += ", " + name;
      }
      final_sets.emplace_back("Access-Control-Expose-Headers",
                              std::move(merged));
      drop_keys.insert("access-control-expose-headers");
    }
  }

  std::string patched;
  patched.reserve(raw_head.size() + 128);
  patched += status_line;
  patched += "\r\n";

  for (const auto& [orig_key, val] : headers) {
    if (drop_keys.count(to_lower_copy(orig_key)) == 0) {
      patched += orig_key;
      patched += ": ";
      patched += val;
      patched += "\r\n";
    }
  }

  for (const auto& [name, val] : final_sets) {
    patched += name;
    patched += ": ";
    patched += val;
    patched += "\r\n";
  }

  patched += "\r\n";
  return patched;
}

}  //  namespace

bool forward_to_backend(int client_fd, const std::string& request,
                        BackendServer& server, int backend_idx,
                        const LuaRequest* lua_req) {
  int backend_fd = socket(server.addr.ss_family, SOCK_STREAM, 0);
  if (backend_fd < 0) {
    std::cerr << "[ERROR] Failed to create socket for backend server.\n";
    return false;
  }

  timeval timeout{};
  timeout.tv_sec = BACKEND_SOCKET_TIMEOUT_S;
  timeout.tv_usec = 0;
  setsockopt(backend_fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
  setsockopt(backend_fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

  if (connect(backend_fd, reinterpret_cast<struct sockaddr*>(&server.addr),
              server.addr_len) < 0) {
    std::cerr << "[ERROR] Failed to connect to backend server: " << server.ip
              << ":" << server.port << '\n';
    server.is_healthy.store(false, std::memory_order_relaxed);
    close(backend_fd);
    return false;
  }

  if (!send_all(backend_fd, request.data(), request.size())) {
    std::cerr << "[ERROR] Failed to send request to backend server.\n";
    server.is_healthy.store(false, std::memory_order_relaxed);
    close(backend_fd);
    return false;
  }

  shutdown(backend_fd, SHUT_WR);

  const bool intercept_response = lua_has_on_response() && lua_req != nullptr;
  bool response_started = false;
  bool finished_ok = true;
  bool headers_done = !intercept_response;
  std::string head_buf;

  while (true) {
    char buffer[4096];
    ssize_t bytes_read = recv(backend_fd, buffer, sizeof(buffer), 0);
    if (bytes_read == 0) {
      break;
    }
    if (bytes_read < 0) {
      if (errno == EINTR) continue;
      std::cerr << "[ERROR] Failed to receive response from backend server.\n";
      server.is_healthy.store(false, std::memory_order_relaxed);
      finished_ok = false;
      break;
    }

    if (!headers_done) {
      head_buf.append(buffer, static_cast<size_t>(bytes_read));
      const size_t header_end = head_buf.find("\r\n\r\n");

      if (header_end != std::string::npos) {
        const std::string raw_head = head_buf.substr(0, header_end);
        const std::string patched_head =
            apply_response_mutations(raw_head, backend_idx, *lua_req);

        if (!send_all(client_fd, patched_head.data(), patched_head.size())) {
          std::cerr
              << "[ERROR] Failed to send patched response headers to client.\n";
          break;
        }
        response_started = true;

        const size_t body_offset = header_end + 4;
        if (body_offset < head_buf.size()) {
          if (!send_all(client_fd, head_buf.data() + body_offset,
                        head_buf.size() - body_offset)) {
            std::cerr << "[ERROR] Failed to send response body to client.\n";
            break;
          }
        }

        head_buf.clear();
        head_buf.shrink_to_fit();
        headers_done = true;
      } else if (head_buf.size() >= MAX_RESPONSE_HEADER_BYTES) {
        if (!send_all(client_fd, head_buf.data(), head_buf.size())) {
          std::cerr << "[ERROR] Failed to send response headers to client.\n";
          break;
        }
        response_started = true;
        head_buf.clear();
        headers_done = true;
      }
      continue;
    }

    if (!send_all(client_fd, buffer, static_cast<size_t>(bytes_read))) {
      std::cerr << "[ERROR] Failed to send response to client.\n";
      break;
    }
    response_started = true;
  }

  if (finished_ok && !headers_done && !head_buf.empty()) {
    if (send_all(client_fd, head_buf.data(), head_buf.size())) {
      response_started = true;
    }
  }

  close(backend_fd);

  if (!finished_ok && !response_started) {
    return false;
  }
  return true;
}