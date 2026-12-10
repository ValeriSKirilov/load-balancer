return {
    on_request = function(req)
        if req.path == "/oom" then
            local t = {}
            local chunk = string.rep("A", 65536)
            for i = 1, 200 do
                t[i] = chunk .. tostring(i)
            end
        end
        return "allow"
    end
}
