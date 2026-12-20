package server

// SettingsFault makes srv ask fail before each step of a settings change
// ("commit", "record", "history", "file"), so a test can fail or hold that step. A
// nil fail takes the hook away.
func SettingsFault(srv *Server, fail func(step string) error) {
	srv.settings.lock.Lock()
	defer srv.settings.lock.Unlock()
	srv.settings.fail = fail
}
