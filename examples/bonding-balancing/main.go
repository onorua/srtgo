package main

import (
	"context"
	"log"
	"net"
	"sync"
	"time"

	"github.com/haivision/srtgo"
)

func main() {
	// Initialize SRT
	srtgo.InitSRT()
	defer srtgo.CleanupSRT()

	log.Println("Starting SRT Bonding Load Balancing Example...")

	// Run the example
	if err := runLoadBalancingExample(); err != nil {
		log.Fatalf("Load balancing example failed: %v", err)
	}

	log.Println("Load balancing example completed successfully!")
}

func runLoadBalancingExample() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Start servers on multiple ports for load balancing
	serverPorts := []uint16{41001, 41002, 41003}
	var wg sync.WaitGroup

	// Start multiple servers
	for _, port := range serverPorts {
		wg.Add(1)
		go func(p uint16) {
			defer wg.Done()
			runBalancingServer(ctx, p)
		}(port)
	}

	// Give servers time to start
	time.Sleep(500 * time.Millisecond)

	// Start load balancing client
	wg.Add(1)
	go func() {
		defer wg.Done()
		runLoadBalancingClient(ctx, serverPorts)
	}()

	wg.Wait()
	return nil
}

func runBalancingServer(ctx context.Context, port uint16) {
	options := map[string]string{
		"blocking":  "0",
		"transtype": "live",
		"latency":   "200",
		"rcvbuf":    "4194304", // 4MB buffer
		"sndbuf":    "4194304", // 4MB buffer
	}

	listener := srtgo.NewSrtSocket("127.0.0.1", port, options)
	if listener == nil {
		log.Printf("Balancing Server %d: Failed to create listener", port)
		return
	}
	defer listener.Close()

	err := listener.Listen(1)
	if err != nil {
		log.Printf("Balancing Server %d: Failed to listen: %v", port, err)
		return
	}

	log.Printf("Balancing Server %d: Listening on port %d", port, port)

	for {
		select {
		case <-ctx.Done():
			log.Printf("Balancing Server %d: Shutting down", port)
			return
		default:
			listener.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			
			conn, addr, err := listener.Accept()
			if err != nil {
				if netErr, ok := err.(interface{ Timeout() bool }); ok && netErr.Timeout() {
					continue
				}
				log.Printf("Balancing Server %d: Accept error: %v", port, err)
				continue
			}

			log.Printf("Balancing Server %d: Accepted connection from %v", port, addr)
			go handleBalancingConnection(ctx, conn, port)
		}
	}
}

func handleBalancingConnection(ctx context.Context, conn *srtgo.SrtSocket, port uint16) {
	defer conn.Close()

	buffer := make([]byte, 1500)
	packetCount := 0
	bytesReceived := int64(0)

	startTime := time.Now()
	lastReport := startTime

	for {
		select {
		case <-ctx.Done():
			duration := time.Since(startTime)
			rate := float64(bytesReceived) / duration.Seconds() / 1024 / 1024 // MB/s
			log.Printf("Balancing Server %d: Shutting down, received %d packets, %.2f MB/s", 
				port, packetCount, rate)
			return
		default:
			conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			
			n, err := conn.Read(buffer)
			if err != nil {
				if netErr, ok := err.(interface{ Timeout() bool }); ok && netErr.Timeout() {
					continue
				}
				log.Printf("Balancing Server %d: Read error: %v", port, err)
				return
			}

			if n > 0 {
				packetCount++
				bytesReceived += int64(n)

				// Report statistics every 5 seconds
				if time.Since(lastReport) >= 5*time.Second {
					duration := time.Since(startTime)
					rate := float64(bytesReceived) / duration.Seconds() / 1024 / 1024 // MB/s
					log.Printf("Balancing Server %d: %d packets, %.2f MB/s", port, packetCount, rate)
					lastReport = time.Now()
				}
			}
		}
	}
}

func runLoadBalancingClient(ctx context.Context, serverPorts []uint16) {
	// Create bonding group for load balancing
	options := map[string]string{
		"blocking":  "0",
		"transtype": "live",
		"latency":   "200",
		"rcvbuf":    "8388608", // 8MB buffer
		"sndbuf":    "8388608", // 8MB buffer
	}

	group := srtgo.NewSrtGroup(srtgo.GroupTypeBroadcast, options)
	if group == nil {
		log.Printf("Load Balancing Client: Failed to create bonding group")
		return
	}
	defer group.Close()

	log.Printf("Load Balancing Client: Created broadcast bonding group for load distribution")

	// Prepare endpoints with different weights for load distribution
	var configs []*srtgo.SrtGroupConfig
	weights := []uint16{100, 150, 200} // Different weights for load distribution

	for i, port := range serverPorts {
		peerAddr := &net.UDPAddr{
			IP:   net.ParseIP("127.0.0.1"),
			Port: int(port),
		}

		weight := weights[i%len(weights)]
		config, err := srtgo.PrepareEndpoint(nil, peerAddr, weight, nil)
		if err != nil {
			log.Printf("Load Balancing Client: Failed to prepare endpoint for port %d: %v", port, err)
			continue
		}

		configs = append(configs, config)
		log.Printf("Load Balancing Client: Prepared endpoint for 127.0.0.1:%d with weight %d", port, weight)
	}

	// Connect to all endpoints as a load balancing group
	err := group.ConnectGroup(configs)
	if err != nil {
		log.Printf("Load Balancing Client: Failed to connect group: %v", err)
		return
	}

	log.Printf("Load Balancing Client: Successfully connected load balancing group")

	// Monitor group health and performance
	go monitorLoadBalancingHealth(ctx, group)

	// Send high-volume data through the bonded connection
	data := make([]byte, 1316) // Standard SRT packet size
	for i := range data {
		data[i] = byte(i % 256)
	}

	packetsSent := 0
	bytesSent := int64(0)
	startTime := time.Now()
	lastReport := startTime

	// High-frequency sending for load balancing demonstration
	ticker := time.NewTicker(5 * time.Millisecond) // 200 packets/second
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			duration := time.Since(startTime)
			rate := float64(bytesSent) / duration.Seconds() / 1024 / 1024 // MB/s
			log.Printf("Load Balancing Client: Shutting down, sent %d packets, %.2f MB/s", 
				packetsSent, rate)
			return
		case <-ticker.C:
			// Send data through the load balancing group
			n, err := group.Write(data)
			if err != nil {
				log.Printf("Load Balancing Client: Write error: %v", err)
				continue
			}

			if n > 0 {
				packetsSent++
				bytesSent += int64(n)

				// Report statistics every 5 seconds
				if time.Since(lastReport) >= 5*time.Second {
					duration := time.Since(startTime)
					rate := float64(bytesSent) / duration.Seconds() / 1024 / 1024 // MB/s
					log.Printf("Load Balancing Client: Sent %d packets, %.2f MB/s", packetsSent, rate)
					lastReport = time.Now()
				}
			}
		}
	}
}

func monitorLoadBalancingHealth(ctx context.Context, group *srtgo.SrtGroup) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			health, err := group.GetGroupHealth()
			if err != nil {
				log.Printf("Load Balancing Health Monitor: Error getting group health: %v", err)
				continue
			}

			log.Printf("Load Balancing Health Monitor: Total=%d, Active=%d, Pending=%d, Broken=%d, Healthy=%v",
				health.TotalMembers, health.ActiveMembers, health.PendingMembers,
				health.BrokenMembers, health.IsHealthy)

			// Show load distribution across members
			for i, member := range health.Members {
				stateStr := getMemberStateString(member.MemberState)
				log.Printf("  Load Balancing Member %d: Socket=%d, State=%s, Weight=%d, Result=%d",
					i, member.SocketID, stateStr, member.Weight, member.Result)
			}

			// Get group statistics
			if stats, err := group.Stats(); err == nil {
				log.Printf("Load Balancing Group Stats: Sent=%d bytes, Received=%d bytes",
					stats.ByteSent, stats.ByteRecv)
			}
		}
	}
}

func getMemberStateString(state int) string {
	switch state {
	case srtgo.MemberStatusIdle:
		return "IDLE"
	case srtgo.MemberStatusPending:
		return "PENDING"
	case srtgo.MemberStatusRunning:
		return "RUNNING"
	case srtgo.MemberStatusBroken:
		return "BROKEN"
	default:
		return "UNKNOWN"
	}
}
