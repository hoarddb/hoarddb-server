package server

// loginAs authenticates c as name, failing the test on a refusal.
func (c *tcpServerClient) loginAs(name, password string) {
	c.t.Helper()
	c.loginResponse(name, password)
}
