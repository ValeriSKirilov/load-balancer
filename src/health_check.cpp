#include "lb/health_check.hpp"

#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <iostream>

#include "lb/constants.hpp"
#include "lb/time_utils.hpp"

namespace {

int parse_status_code(const std::string& response) {
  if (response.size() < 12 || response.compare(0, 5, "HTTP/") != 0) return -1;
  size_t space = response.find(' ');
  if (space == std::string::npos || space + 4 > response.size()) return -1;
  int code = 0;
  for (size_t i = space + 1; i < space + 4; ++i) {
    if (response[i] < '0' || response[i] > '9') return -1;
    code = code * 10 + (response[i] - '0');
  }
  return code;
}

}  // namespace

bool health_check(BackendServer& server) {
  int sockFd = socket(server.addr.ss_family, SOCK_STREAM, 0);
  if (sockFd < 0) {
    std::cerr << "[ERROR] Failed to create socket for health check.\n";
    return false;
  }

  timeval timeout{};
  timeout.tv_sec = BACKEND_SOCKET_TIMEOUT_S;
  timeout.tv_usec = 0;
  setsockopt(sockFd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
  setsockopt(sockFd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

  bool healthy = false;

  if (connect(sockFd, reinterpret_cast<struct sockaddr*>(&server.addr),
              server.addr_len) == 0) {
    const std::string request = std::string("GET ") + HEALTH_CHECK_PATH +
                                " HTTP/1.1\r\nHost: " + server.ip + ":" +
                                std::to_string(server.port) +
                                "\r\nConnection: close\r\n\r\n";

    if (send(sockFd, request.c_str(), request.size(), 0) ==
        static_cast<ssize_t>(request.size())) {
      std::string response;
      char buffer[512];
      while (response.size() < 16) {
        ssize_t n = recv(sockFd, buffer, sizeof(buffer), 0);
        if (n <= 0) break;
        response.append(buffer, static_cast<size_t>(n));
      }
      int status = parse_status_code(response);
      healthy = status >= 100 && status < 500;
    }
  }
  close(sockFd);

  if (!healthy) {
    bool was_healthy = server.is_healthy.exchange(false);
    if (was_healthy) {
      std::cerr << "[HEALTH] Backend " << server.ip << ":" << server.port
                << " is DOWN\n";
    }
    return false;
  }

  bool was_healthy = server.is_healthy.exchange(true);
  if (!was_healthy) {
    std::cerr << "[HEALTH] Backend " << server.ip << ":" << server.port
              << " is back UP\n";
  }
  server.last_response_time.store(current_time_ms());
  return true;
}

std::thread start_health_thread(std::vector<BackendServer>& servers,
                                const std::atomic<bool>& running) {
  return std::thread([&servers, &running] {
    while (running.load()) {
      for (auto& server : servers) {
        health_check(server);
      }
      for (int waited = 0; waited < HEALTH_CHECK_INTERVAL_MS && running.load();
           waited += 100) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }
    }
  });
}