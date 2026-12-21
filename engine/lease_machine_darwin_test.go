package engine

import (
	"syscall"
	"testing"
)

// Neither a new host name nor a correction to the boot time should
// separate two processes in the same boot session.
func TestLeaseMachineUsesOnlyTheDarwinBootSession(t *testing.T) {
	session, err := syscall.Sysctl("kern.bootsessionuuid")
	if err != nil || session == "" || session == "00000000-0000-0000-0000-000000000000" {
		if machine := thisMachine(); machine != "" {
			t.Fatalf("machine %q without a boot session UUID", machine)
		}
		return
	}
	if machine := thisMachine(); machine != "darwin "+session {
		t.Fatalf("machine %q, want only the Darwin boot session %q", machine, session)
	}
}
