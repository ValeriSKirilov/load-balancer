return {
    on_response = function(req, res)
        return {
            ["X-Safe"] = "ok",
            ["X-Evil"] = "bad\r\nSet-Cookie: hacked=1"
        }
    end
}
