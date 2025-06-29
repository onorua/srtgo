package srtgo

import (
	"net"
	"testing"
	"time"
)

func TestSrtGroupCreation(t *testing.T) {
	InitSRT()
	defer CleanupSRT()

	options := map[string]string{
		"blocking": "0",
		"latency":  "200",
	}

	// Test creating different group types
	groupTypes := []int{GroupTypeBackup, GroupTypeBroadcast}
	groupNames := []string{"Backup", "Broadcast"}

	for i, groupType := range groupTypes {
		t.Run(groupNames[i], func(t *testing.T) {
			group := NewSrtGroup(groupType, options)
			if group == nil {
				t.Fatalf("Failed to create %s group", groupNames[i])
			}
			defer group.Close()

			if group.GetGroupType() != groupType {
				t.Errorf("Expected group type %d, got %d", groupType, group.GetGroupType())
			}

			if group.IsBlocking() {
				t.Error("Expected non-blocking group")
			}
		})
	}
}

func TestSrtGroupSocketOptions(t *testing.T) {
	InitSRT()
	defer CleanupSRT()

	options := map[string]string{
		"blocking": "0",
		"latency":  "300",
	}

	group := NewSrtGroup(GroupTypeBackup, options)
	if group == nil {
		t.Fatal("Failed to create group")
	}
	defer group.Close()

	// Test setting and getting integer options
	t.Run("IntegerOptions", func(t *testing.T) {
		err := group.SetSockOptInt(SRTO_LATENCY, 500)
		if err != nil {
			t.Errorf("Failed to set latency: %v", err)
		}

		latency, err := group.GetSockOptInt(SRTO_LATENCY)
		if err != nil {
			t.Errorf("Failed to get latency: %v", err)
		}

		if latency != 500 {
			t.Errorf("Expected latency 500, got %d", latency)
		}
	})

	// Test setting and getting boolean options
	t.Run("BooleanOptions", func(t *testing.T) {
		err := group.SetSockOptBool(SRTO_TSBPDMODE, true)
		if err != nil {
			t.Errorf("Failed to set TSBPD mode: %v", err)
		}

		tsbpd, err := group.GetSockOptBool(SRTO_TSBPDMODE)
		if err != nil {
			t.Errorf("Failed to get TSBPD mode: %v", err)
		}

		if !tsbpd {
			t.Error("Expected TSBPD mode to be true")
		}
	})

	// Test setting and getting string options
	t.Run("StringOptions", func(t *testing.T) {
		streamID := "test-stream-123"
		err := group.SetSockOptString(SRTO_STREAMID, streamID)
		if err != nil {
			t.Errorf("Failed to set stream ID: %v", err)
		}

		retrievedID, err := group.GetSockOptString(SRTO_STREAMID, 256)
		if err != nil {
			t.Errorf("Failed to get stream ID: %v", err)
		}

		if retrievedID != streamID {
			t.Errorf("Expected stream ID '%s', got '%s'", streamID, retrievedID)
		}
	})
}

func TestSrtGroupEndpointPreparation(t *testing.T) {
	InitSRT()
	defer CleanupSRT()

	// Test preparing endpoints
	peerAddr := &net.UDPAddr{
		IP:   net.ParseIP("127.0.0.1"),
		Port: 9999,
	}

	sourceAddr := &net.UDPAddr{
		IP:   net.ParseIP("127.0.0.1"),
		Port: 0, // Let system choose
	}

	config, err := PrepareEndpoint(sourceAddr, peerAddr, 100, nil)
	if err != nil {
		t.Fatalf("Failed to prepare endpoint: %v", err)
	}

	if config.PeerAddr.String() != peerAddr.String() {
		t.Errorf("Expected peer address %s, got %s", peerAddr.String(), config.PeerAddr.String())
	}

	if config.Weight != 100 {
		t.Errorf("Expected weight 100, got %d", config.Weight)
	}
}

func TestSrtSocketConfig(t *testing.T) {
	InitSRT()
	defer CleanupSRT()

	config := CreateSocketConfig()
	if config == nil {
		t.Fatal("Failed to create socket config")
	}

	// Test adding different types of options
	tests := []struct {
		name   string
		option int
		value  interface{}
	}{
		{"Latency", SRTO_LATENCY, int32(200)},
		{"MaxBW", SRTO_MAXBW, int64(1000000)},
		{"StreamID", SRTO_STREAMID, "test-config"},
		{"TSBPD", SRTO_TSBPDMODE, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := config.AddOption(test.option, test.value)
			if err != nil {
				t.Errorf("Failed to add option %s: %v", test.name, err)
			}
		})
	}
}

func TestSrtGroupHealth(t *testing.T) {
	InitSRT()
	defer CleanupSRT()

	options := map[string]string{
		"blocking": "0",
		"latency":  "200",
	}

	group := NewSrtGroup(GroupTypeBackup, options)
	if group == nil {
		t.Fatal("Failed to create group")
	}
	defer group.Close()

	// Test getting group data (should be empty initially)
	members, err := group.GetGroupData()
	if err != nil {
		t.Errorf("Failed to get group data: %v", err)
	}

	if len(members) != 0 {
		t.Errorf("Expected 0 members, got %d", len(members))
	}

	// Test member count
	count, err := group.GetMemberCount()
	if err != nil {
		t.Errorf("Failed to get member count: %v", err)
	}

	if count != 0 {
		t.Errorf("Expected 0 members, got %d", count)
	}

	// Test health check
	healthy, err := group.IsHealthy()
	if err != nil {
		t.Errorf("Failed to check health: %v", err)
	}

	if healthy {
		t.Error("Expected group to be unhealthy with no members")
	}

	// Test detailed health
	health, err := group.GetGroupHealth()
	if err != nil {
		t.Errorf("Failed to get group health: %v", err)
	}

	if health.TotalMembers != 0 {
		t.Errorf("Expected 0 total members, got %d", health.TotalMembers)
	}

	if health.IsHealthy {
		t.Error("Expected group to be unhealthy")
	}
}

func TestSrtGroupStats(t *testing.T) {
	InitSRT()
	defer CleanupSRT()

	options := map[string]string{
		"blocking": "0",
		"latency":  "200",
	}

	group := NewSrtGroup(GroupTypeBackup, options)
	if group == nil {
		t.Fatal("Failed to create group")
	}
	defer group.Close()

	// Test getting stats
	stats, err := group.Stats()
	if err != nil {
		t.Errorf("Failed to get group stats: %v", err)
	}

	if stats == nil {
		t.Error("Expected non-nil stats")
	}

	// Test getting group state
	state, err := group.GetGroupState()
	if err != nil {
		t.Errorf("Failed to get group state: %v", err)
	}

	// Group should exist and be in some valid state
	if state < 0 {
		t.Errorf("Expected valid group state, got %d", state)
	}
}

func TestSrtGroupDeadlines(t *testing.T) {
	InitSRT()
	defer CleanupSRT()

	options := map[string]string{
		"blocking": "0",
		"latency":  "200",
	}

	group := NewSrtGroup(GroupTypeBackup, options)
	if group == nil {
		t.Fatal("Failed to create group")
	}
	defer group.Close()

	// Test setting deadlines (should not panic)
	deadline := time.Now().Add(5 * time.Second)
	group.SetReadDeadline(deadline)
	group.SetWriteDeadline(deadline)
}

func BenchmarkSrtGroupCreation(b *testing.B) {
	InitSRT()
	defer CleanupSRT()

	options := map[string]string{
		"blocking": "0",
		"latency":  "200",
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		group := NewSrtGroup(GroupTypeBackup, options)
		if group != nil {
			group.Close()
		}
	}
}

func BenchmarkSrtGroupOptions(b *testing.B) {
	InitSRT()
	defer CleanupSRT()

	options := map[string]string{
		"blocking": "0",
		"latency":  "200",
	}

	group := NewSrtGroup(GroupTypeBackup, options)
	if group == nil {
		b.Fatal("Failed to create group")
	}
	defer group.Close()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		group.SetSockOptInt(SRTO_LATENCY, int32(200+i%100))
	}
}
