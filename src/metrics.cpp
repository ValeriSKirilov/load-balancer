#include "lb/metrics.hpp"

#include <atomic>
#include <iomanip>
#include <ios>
#include <sstream>

#include "lb/algorithms.hpp"
#include "lb/lua_engine.hpp"

namespace {
std::atomic<long long> blocked_attacks{0};

std::string json_escape(const std::string& s) {
  std::string out;
  out.reserve(s.size());
  for (char c : s) {
    switch (c) {
      case '"':
        out += "\\\"";
        break;
      case '\\':
        out += "\\\\";
        break;
      case '\n':
        out += "\\n";
        break;
      case '\r':
        out += "\\r";
        break;
      case '\t':
        out += "\\t";
        break;
      default:
        out += c;
        break;
    }
  }
  return out;
}

}  // namespace

void record_blocked_attack() {
  blocked_attacks.fetch_add(1, std::memory_order_relaxed);
}

long long get_blocked_attacks() {
  return blocked_attacks.load(std::memory_order_relaxed);
}

std::string build_metrics_json(const std::vector<BackendServer>& servers) {
  std::ostringstream oss;
  oss << "{\n";
  oss << "  \"active_algorithm\": \""
      << json_escape(get_active_algorithm_name()) << "\",\n";

  const auto lua_algos = lua_get_algorithm_names();
  oss << "  \"lua_algorithms\": [";
  for (size_t i = 0; i < lua_algos.size(); ++i) {
    oss << "\"" << json_escape(lua_algos[i]) << "\"";
    if (i + 1 < lua_algos.size()) {
      oss << ", ";
    }
  }
  oss << "],\n";

  oss << "  \"blocked_attacks\": " << get_blocked_attacks() << ",\n";
  oss << "  \"backend_servers\": [\n";

  for (size_t i = 0; i < servers.size(); ++i) {
    oss << "    {" << "\"ip\": \"" << json_escape(servers[i].ip) << "\", "
        << "\"port\": " << servers[i].port << ", " << "\"healthy\": "
        << (servers[i].is_healthy.load(std::memory_order_relaxed) ? "true"
                                                                  : "false")
        << ", " << "\"active_connections\": "
        << servers[i].active_connections.load(std::memory_order_relaxed) << ", "
        << "\"avg_latency_ms\": " << std::fixed << std::setprecision(2)
        << servers[i].avg_latency_us.load(std::memory_order_relaxed) / 1000.0
        << std::defaultfloat << "}";
    if (i + 1 < servers.size()) {
      oss << ",";
    }
    oss << '\n';
  }

  oss << "  ]\n";
  oss << "}\n";
  return oss.str();
}