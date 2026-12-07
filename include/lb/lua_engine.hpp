#pragma once

#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "lb/backend_server.hpp"

struct LuaRequest {
  std::string method;
  std::string path;
  std::string client_ip;
  std::unordered_map<std::string, std::string> headers;
};

enum class LuaAction { ALLOW, BLOCK, ROUTE };

struct LuaRequestDecision {
  LuaAction action{LuaAction::ALLOW};
  int status_code{403};
  std::string body;
  int backend_idx{-1};
};

struct LuaResponse {
  int status_code{200};
  int backend_idx{-1};
  std::unordered_map<std::string, std::string> headers;
};

struct LuaResponseMutation {
  std::vector<std::pair<std::string, std::string>> set_headers;
  std::vector<std::string> remove_headers;
};

bool init_lua_scripts(const std::string& comma_separated_paths);

bool lua_has_on_request();
bool lua_has_on_response();
bool lua_has_algorithms(const std::string& name);
std::vector<std::string> lua_get_algorithm_names();

LuaRequestDecision run_lua_on_request(const LuaRequest& req);

LuaResponseMutation run_lua_on_response(const LuaRequest& req,
                                        const LuaResponse& res);

int run_lua_algorithm(const std::string& name, const LuaRequest& req,
                      const std::vector<BackendServer>& servers);