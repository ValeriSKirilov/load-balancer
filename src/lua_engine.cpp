#include "lb/lua_engine.hpp"

#ifdef LB_ENABLE_LUA

#include <cctype>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <lua.hpp>
#include <sstream>
#include <unordered_set>

namespace {

constexpr size_t MAX_LUA_MEM = 4 * 1024 * 1024;
constexpr int MAX_LUA_INSTRUCTIONS = 100000;

struct LoadedScript {
  std::string name;
  std::string source;
};

std::vector<LoadedScript> g_scripts;
bool g_has_on_request = false;
bool g_has_on_response = false;
std::unordered_set<std::string> g_algo_names;
std::vector<std::string> g_algo_name_list;

}  // namespace

namespace {

void open_safe_libs(lua_State* L) {
  static constexpr luaL_Reg safe_libs[] = {
      {LUA_GNAME, luaopen_base},
      {LUA_STRLIBNAME, luaopen_string},
      {LUA_TABLIBNAME, luaopen_table},
      {LUA_MATHLIBNAME, luaopen_math},
  };

  for (const auto& lib : safe_libs) {
    luaL_requiref(L, lib.name, lib.func, 1);
    lua_pop(L, 1);
  }

  static constexpr const char* blocked_globals[] = {
      "dofile",
      "loadfile",
      "load",
      "collectgarbage",
  };

  for (const char* name : blocked_globals) {
    lua_pushnil(L);
    lua_setglobal(L, name);
  }
}

void timeout_hook(lua_State* L, lua_Debug* /*ar*/) {
  luaL_error(L, "Lua instruction budget exceeded");
}

void* capped_alloc(void* ud, void* ptr, size_t osize, size_t nsize) {
  size_t* mem_used = static_cast<size_t*>(ud);
  if (nsize == 0) {
    if (ptr != nullptr) {
      *mem_used -= osize;
    }
    std::free(ptr);
    return nullptr;
  }

  size_t old_bytes;
  if (ptr == nullptr) {
    old_bytes = 0;
  } else {
    old_bytes = osize;
  }

  size_t base = *mem_used - old_bytes;
  if (nsize > MAX_LUA_MEM - base) {
    return nullptr;
  }

  void* new_ptr = std::realloc(ptr, nsize);
  if (new_ptr != nullptr) {
    *mem_used = *mem_used - old_bytes + nsize;
  }
  return new_ptr;
}

std::string trim(const std::string& str) {
  size_t start = 0;
  while (start < str.size() &&
         std::isspace(static_cast<unsigned char>(str[start]))) {
    ++start;
  }
  size_t end = str.size();
  while (end > start &&
         std::isspace(static_cast<unsigned char>(str[end - 1]))) {
    --end;
  }
  return str.substr(start, end - start);
}

std::vector<std::string> split_paths(const std::string& csv) {
  std::vector<std::string> paths;
  std::istringstream ss(csv);
  std::string path;
  while (std::getline(ss, path, ',')) {
    std::string trimmed_path = trim(path);
    if (!trimmed_path.empty()) {
      paths.push_back(trimmed_path);
    }
  }
  return paths;
}

bool read_file(const std::string& path, std::string& out) {
  std::ifstream file(path);
  if (!file.is_open()) {
    std::cerr << "Failed to open Lua script file: " << path << std::endl;
    return false;
  }
  std::ostringstream oss;
  oss << file.rdbuf();
  out = oss.str();
  return true;
}

struct ThreadLuaVM {
  size_t mem_used{0};
  lua_State* L{nullptr};
  std::vector<int> on_request_refs;
  std::vector<int> on_response_refs;
  std::unordered_map<std::string, int> algo_refs;
  bool initialized{false};

  ThreadLuaVM() = default;
  ThreadLuaVM(const ThreadLuaVM&) = delete;
  ThreadLuaVM& operator=(const ThreadLuaVM&) = delete;

  ~ThreadLuaVM() {
    if (L != nullptr) {
      lua_close(L);
      L = nullptr;
    }
  }

  bool load_all(const std::vector<LoadedScript>& scripts) {
    L = lua_newstate(capped_alloc, &mem_used);
    if (!L) {
      std::cerr << "[LUA] Failed to create Lua state." << std::endl;
      return false;
    }
    open_safe_libs(L);

    for (const auto& script : scripts) {
      std::string chunk_name = "@" + script.name;
      if (luaL_loadbufferx(L, script.source.data(), script.source.size(),
                           chunk_name.c_str(), "t") != LUA_OK) {
        const char* err = lua_tostring(L, -1);
        std::cerr << "[LUA] Load error in script " << script.name << ": "
                  << (err ? err : "unknown error") << '\n';
        lua_settop(L, 0);
        return false;
      }

      lua_sethook(L, timeout_hook, LUA_MASKCOUNT, MAX_LUA_INSTRUCTIONS);
      int status = lua_pcall(L, 0, 1, 0);
      lua_sethook(L, nullptr, 0, 0);
      if (status != LUA_OK) {
        const char* err = lua_tostring(L, -1);
        std::cerr << "[LUA] Error running script " << script.name << ": "
                  << (err ? err : "unknown error") << '\n';
        lua_settop(L, 0);
        return false;
      }

      if (!lua_istable(L, -1)) {
        std::cerr << "[LUA] Expected a table as the result of script "
                  << script.name << std::endl;
        lua_settop(L, 0);
        return false;
      }

      lua_getfield(L, -1, "on_request");
      if (lua_isfunction(L, -1)) {
        on_request_refs.push_back(luaL_ref(L, LUA_REGISTRYINDEX));
      } else {
        lua_pop(L, 1);
      }

      lua_getfield(L, -1, "on_response");
      if (lua_isfunction(L, -1)) {
        on_response_refs.push_back(luaL_ref(L, LUA_REGISTRYINDEX));
      } else {
        lua_pop(L, 1);
      }

      lua_getfield(L, -1, "algorithms");
      if (lua_istable(L, -1)) {
        lua_pushnil(L);
        while (lua_next(L, -2) != 0) {
          if (lua_type(L, -2) == LUA_TSTRING && lua_isfunction(L, -1)) {
            std::string algo_name = lua_tostring(L, -2);
            auto existing = algo_refs.find(algo_name);
            if (existing != algo_refs.end()) {
              luaL_unref(L, LUA_REGISTRYINDEX, existing->second);
            }
            algo_refs[algo_name] = luaL_ref(L, LUA_REGISTRYINDEX);
          } else {
            lua_pop(L, 1);
          }
        }
      }
      lua_pop(L, 1);
      lua_pop(L, 1);
    }
    return true;
  }
};

ThreadLuaVM& get_thread_vm() {
  thread_local ThreadLuaVM vm;
  if (!vm.initialized) {
    vm.initialized = true;
    if (!g_scripts.empty()) {
      vm.load_all(g_scripts);
    }
  }

  return vm;
}

}  // namespace

namespace {

void push_request_table(lua_State* L, const LuaRequest& req) {
  lua_newtable(L);

  lua_pushlstring(L, req.method.data(), req.method.size());
  lua_setfield(L, -2, "method");

  lua_pushlstring(L, req.path.data(), req.path.size());
  lua_setfield(L, -2, "path");

  lua_pushlstring(L, req.client_ip.data(), req.client_ip.size());
  lua_setfield(L, -2, "client_ip");

  lua_newtable(L);
  for (const auto& [key, val] : req.headers) {
    lua_pushlstring(L, val.data(), val.size());
    lua_setfield(L, -2, key.data());
  }
  lua_setfield(L, -2, "headers");
}

void push_response_table(lua_State* L, const LuaResponse& res) {
  lua_newtable(L);

  lua_pushinteger(L, res.status_code);
  lua_setfield(L, -2, "status_code");

  lua_pushinteger(L, res.backend_idx);
  lua_setfield(L, -2, "backend_idx");

  for (const auto& [key, val] : res.headers) {
    lua_pushlstring(L, val.data(), val.size());
    lua_setfield(L, -2, key.data());
  }
  lua_setfield(L, -2, "headers");
}

void push_backends_table(lua_State* L,
                         const std::vector<BackendServer>& servers) {
  lua_newtable(L);
  for (size_t i = 0; i < servers.size(); ++i) {
    lua_newtable(L);

    lua_pushinteger(L, static_cast<lua_Integer>(i));
    lua_setfield(L, -2, "id");

    lua_pushlstring(L, servers[i].ip.data(), servers[i].ip.size());
    lua_setfield(L, -2, "ip");

    lua_pushinteger(L, servers[i].port);
    lua_setfield(L, -2, "port");

    lua_pushinteger(L, servers[i].weight);
    lua_setfield(L, -2, "weight");

    lua_pushboolean(L, servers[i].is_healthy.load(std::memory_order_relaxed));
    lua_setfield(L, -2, "healthy");

    lua_pushinteger(
        L, servers[i].active_connections.load(std::memory_order_relaxed));
    lua_setfield(L, -2, "active_connections");

    lua_pushinteger(L,
                    servers[i].avg_latency_us.load(std::memory_order_relaxed));
    lua_setfield(L, -2, "avg_latency_us");

    lua_rawseti(L, -2, static_cast<lua_Integer>(i + 1));
  }
}

}  // namespace

bool init_lua_scripts(const std::string& comma_separated_paths) {
  g_scripts.clear();
  g_algo_names.clear();
  g_algo_name_list.clear();
  g_has_on_request = false;
  g_has_on_response = false;

  std::vector<LoadedScript> loaded;
  const auto paths = split_paths(comma_separated_paths);
  if (paths.empty()) {
    return false;
  }

  for (const auto& path : paths) {
    std::string source;
    if (!read_file(path, source)) {
      return false;
    }
    loaded.push_back(LoadedScript{path, std::move(source)});
  }

  ThreadLuaVM validator;
  if (!validator.load_all(loaded)) {
    return false;
  }

  g_scripts = std::move(loaded);
  g_has_on_request = !validator.on_request_refs.empty();
  g_has_on_response = !validator.on_response_refs.empty();

  for (const auto& entry : validator.algo_refs) {
    g_algo_names.insert(entry.first);
    g_algo_name_list.push_back(entry.first);
  }

  return true;
}

bool lua_has_on_request() { return g_has_on_request; }

bool lua_has_on_response() { return g_has_on_response; }

bool lua_has_algorithm(const std::string& name) {
  return g_algo_names.count(name) > 0;
}

std::vector<std::string> lua_get_algorithm_names() { return g_algo_name_list; }

LuaRequestDecision run_lua_on_request(const LuaRequest& req) {
  if (!g_has_on_request) {
    return LuaRequestDecision{};
  }

  ThreadLuaVM& vm = get_thread_vm();
  if (!vm.L || vm.on_request_refs.empty()) {
    return LuaRequestDecision{};
  }

  LuaRequestDecision final_decision;
  lua_State* L = vm.L;

  for (int fn_ref : vm.on_request_refs) {
    lua_rawgeti(L, LUA_REGISTRYINDEX, fn_ref);
    push_request_table(L, req);

    lua_sethook(L, timeout_hook, LUA_MASKCOUNT, MAX_LUA_INSTRUCTIONS);
    int status = lua_pcall(L, 1, 3, 0);
    lua_sethook(L, nullptr, 0, 0);

    if (status != LUA_OK) {
      const char* err = lua_tostring(L, -1);
      std::cerr << "[LUA] Error calling on_request: "
                << (err ? err : "unknown error") << '\n';
      lua_settop(L, 0);
      continue;
    }

    if (lua_type(L, -3) == LUA_TSTRING) {
      size_t action_len = 0;
      const char* action_ptr = lua_tolstring(L, -3, &action_len);
      std::string action(action_ptr, action_len);

      if (action == "block" || action == "respond") {
        LuaRequestDecision block_decision;
        block_decision.action = LuaAction::BLOCK;

        if (lua_isinteger(L, -2)) {
          lua_Integer code = lua_tointeger(L, -2);
          if (code >= 100 && code <= 599) {
            block_decision.status_code = static_cast<int>(code);
          }
        }

        if (lua_type(L, -1) == LUA_TSTRING) {
          size_t body_len = 0;
          const char* body_ptr = lua_tolstring(L, -1, &body_len);
          block_decision.body.assign(body_ptr, body_len);
        }

        lua_settop(L, 0);
        return block_decision;
      }

      if (action == "route" && lua_isinteger(L, -2) &&
          final_decision.action == LuaAction::ALLOW) {
        final_decision.action = LuaAction::ROUTE;
        final_decision.backend_idx = static_cast<int>(lua_tointeger(L, -2));
      }
    }

    lua_settop(L, 0);
  }

  return final_decision;
}

LuaResponseMutation run_lua_on_response(const LuaRequest& req,
                                        const LuaResponse& res) {
  if (!g_has_on_response) {
    return LuaResponseMutation{};
  }

  ThreadLuaVM& vm = get_thread_vm();
  if (!vm.L || vm.on_response_refs.empty()) {
    return LuaResponseMutation{};
  }

  auto is_safe_header_name = [](const std::string& s) {
    if (s.empty()) return false;
    for (char c : s) {
      if (c == '\r' || c == '\n' || c == '\0' || c == ':') return false;
    }
    return true;
  };

  auto is_safe_header_value = [](const std::string& s) {
    for (char c : s) {
      if (c == '\r' || c == '\n' || c == '\0') return false;
    }
    return true;
  };

  LuaResponseMutation mutation;
  lua_State* L = vm.L;

  for (int fn_ref : vm.on_response_refs) {
    lua_rawgeti(L, LUA_REGISTRYINDEX, fn_ref);
    push_request_table(L, req);
    push_response_table(L, res);

    lua_sethook(L, timeout_hook, LUA_MASKCOUNT, MAX_LUA_INSTRUCTIONS);
    int status = lua_pcall(L, 2, 1, 0);
    lua_sethook(L, nullptr, 0, 0);

    if (status != LUA_OK) {
      const char* err = lua_tostring(L, -1);
      std::cerr << "[LUA] Error calling on_response: "
                << (err ? err : "unknown error") << '\n';
      lua_settop(L, 0);
      continue;
    }

    if (lua_istable(L, -1)) {
      lua_pushnil(L);
      while (lua_next(L, -2) != 0) {
        if (lua_type(L, -2) == LUA_TSTRING) {
          size_t key_len = 0;
          const char* key_ptr = lua_tolstring(L, -2, &key_len);
          std::string key(key_ptr, key_len);

          if (is_safe_header_name(key)) {
            if (lua_type(L, -1) == LUA_TSTRING) {
              size_t val_len = 0;
              const char* val_ptr = lua_tolstring(L, -1, &val_len);
              std::string val(val_ptr, val_len);

              if (is_safe_header_value(val)) {
                mutation.set_headers.emplace_back(std::move(key),
                                                  std::move(val));
              }
            } else if (lua_isboolean(L, -1) && !lua_toboolean(L, -1)) {
              mutation.remove_headers.push_back(std::move(key));
            }
          }
        }
        lua_pop(L, 1);
      }
    }

    lua_settop(L, 0);
  }

  return mutation;
}

int run_lua_algorithm(const std::string& name, const LuaRequest& req,
                      const std::vector<BackendServer>& servers) {
  if (servers.empty() || !lua_has_algorithm(name)) {
    return -1;
  }

  ThreadLuaVM& vm = get_thread_vm();
  if (!vm.L) {
    return -1;
  }

  auto it = vm.algo_refs.find(name);
  if (it == vm.algo_refs.end()) {
    return -1;
  }

  lua_State* L = vm.L;
  lua_rawgeti(L, LUA_REGISTRYINDEX, it->second);
  push_request_table(L, req);
  push_backends_table(L, servers);

  lua_sethook(L, timeout_hook, LUA_MASKCOUNT, MAX_LUA_INSTRUCTIONS);
  int status = lua_pcall(L, 2, 1, 0);
  lua_sethook(L, nullptr, 0, 0);

  if (status != LUA_OK) {
    const char* err = lua_tostring(L, -1);
    std::cerr << "[LUA] Error calling algorithm '" << name
              << "': " << (err ? err : "unknown error") << '\n';
    lua_settop(L, 0);
    return -1;
  }

  int chosen_idx = -1;
  if (lua_isinteger(L, -1)) {
    lua_Integer idx = lua_tointeger(L, -1);
    if (idx >= 0 && static_cast<size_t>(idx) < servers.size() &&
        servers[static_cast<size_t>(idx)].is_healthy.load(
            std::memory_order_relaxed)) {
      chosen_idx = static_cast<int>(idx);
    }
  }

  lua_settop(L, 0);
  return chosen_idx;
}

#else

bool init_lua_scripts(const std::string& comma_separated_paths) {
  return comma_separated_paths.empty();
}

bool lua_has_on_request() { return false; }
bool lua_has_on_response() { return false; }
bool lua_has_algorithm(const std::string&) { return false; }
std::vector<std::string> lua_get_algorithm_names() { return {}; }
LuaRequestDecision run_lua_on_request(const LuaRequest&) { return {}; }
LuaResponseMutation run_lua_on_response(const LuaRequest&, const LuaResponse&) {
  return {};
}
int run_lua_algorithm(const std::string&, const LuaRequest&,
                      const std::vector<BackendServer>&) {
  return -1;
}

#endif