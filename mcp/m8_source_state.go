package mcp

// ToolRegistered reports whether the server registers a tool under name.
func (s *Server) ToolRegistered(name string) bool {
	return s.hasToolNamed(name)
}
