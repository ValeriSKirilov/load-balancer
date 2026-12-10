return {
    on_request = function(req)
        local ua = req.headers["user-agent"] or ""

        -- 1. Custom WAF rule (403)
        if string.find(ua, "BadBot") then
            return "block", 403, "Blocked by Lua policy: BadBot\n"
        end

        -- 2. API key gate (401)
        if string.find(req.path, "^/api/") and req.headers["x-api-key"] ~= "secret123" then
            return "block", 401, "Unauthorized: missing or invalid x-api-key\n"
        end

        -- 3. Path pinning -> Backend 0 (port 9001)
        if string.find(req.path, "^/admin") then
            return "route", 0
        end

        -- 4. Canary header pinning -> Backend 2 (port 9003)
        if req.headers["x-canary"] == "1" then
            return "route", 2
        end

        return "allow"
    end,

    on_response = function(req, res)
        return {
            ["X-Proxy-Engine"] = "Lua-5.4",
            ["X-Served-By-Backend"] = tostring(res.backend_idx),
            ["X-Original-Path"] = req.path,
            ["Server"] = false, -- strip Python's default Server header
        }
    end
}