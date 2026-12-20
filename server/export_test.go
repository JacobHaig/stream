package server

// SettingsFault makes srv ask fail before each step of a settings change
// ("commit", "record", "history", "file"), so a test can fail or hold that step. A
// nil fail takes the hook away.
func SettingsFault(srv *Server, fail func(step string) error) {
	srv.settings.lock.Lock()
	defer srv.settings.lock.Unlock()
	srv.settings.fail = fail
}

// RouteRoles returns every route pattern with the role it needs ("" for a
// public route).
func RouteRoles() map[string]string {
	roles := make(map[string]string, len(routeAccess))
	for pattern, rule := range routeAccess {
		roles[pattern] = string(rule.role)
	}
	return roles
}

// BodyScoped reports whether a route checks the pipeline in its body.
func BodyScoped(pattern string) bool { return routeAccess[pattern].bodyScope }

// RegisteredRoutes returns the patterns srv registered.
func RegisteredRoutes(srv *Server) []string { return srv.registeredRoutes() }
