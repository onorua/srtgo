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

	log.Println("Starting SRT Bonding Redundancy Example...")

	// Run the example
	if err := runBondingExample(); err != nil {
		log.Fatalf("Bonding example failed: %v", err)
	}

	log.Println("Bonding example completed successfully!")
}

func runBondingExample() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Start servers on multiple ports for redundancy
	serverPorts := []uint16{40001, 40002, 40003}
	var wg sync.WaitGroup

	// Start multiple servers
	for _, port := range serverPorts {
		wg.Add(1)
		go func(p uint16) {
			defer wg.Done()
			runServer(ctx, p)
		}(port)
	}

	// Give servers time to start
	time.Sleep(500 * time.Millisecond)

	// Start bonded client
	wg.Add(1)
	go func() {
		defer wg.Done()
		runBondedClient(ctx, serverPorts)
	}()

	wg.Wait()
	return nil
}

func runServer(ctx context.Context, port uint16) {
	options := map[string]string{
		"blocking":  "0",
		"transtype": "live",
		"latency":   "200",
	}

	listener := srtgo.NewSrtSocket("127.0.0.1", port, options)
	if listener == nil {
		log.Printf("Server %d: Failed to create listener", port)
		return
	}
	defer listener.Close()

	err := listener.Listen(1)
	if err != nil {
		log.Printf("Server %d: Failed to listen: %v", port, err)
		return
	}

	log.Printf("Server %d: Listening on port %d", port, port)

	for {
		select {
		case <-ctx.Done():
			log.Printf("Server %d: Shutting down", port)
			return
		default:
			// Set accept timeout
			listener.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			
			conn, addr, err := listener.Accept()
			if err != nil {
				// Check if it's a timeout (expected)
				if netErr, ok := err.(interface{ Timeout() bool }); ok && netErr.Timeout() {
					continue
				}
				log.Printf("Server %d: Accept error: %v", port, err)
				continue
			}

			log.Printf("Server %d: Accepted connection from %v", port, addr)
			go handleServerConnection(ctx, conn, port)
		}
	}
}

func handleServerConnection(ctx context.Context, conn *srtgo.SrtSocket, port uint16) {
	defer conn.Close()

	buffer := make([]byte, 1500)
	packetCount := 0

	for {
		select {
		case <-ctx.Done():
			log.Printf("Server %d: Connection handler shutting down, received %d packets", port, packetCount)
			return
		default:
			conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			
			n, err := conn.Read(buffer)
			if err != nil {
				if netErr, ok := err.(interface{ Timeout() bool }); ok && netErr.Timeout() {
					continue
				}
				log.Printf("Server %d: Read error: %v", port, err)
				return
			}

			if n > 0 {
				packetCount++
				if packetCount%100 == 0 {
					log.Printf("Server %d: Received %d packets", port, packetCount)
				}

				// Echo the data back
				_, err = conn.Write(buffer[:n])
				if err != nil {
					log.Printf("Server %d: Write error: %v", port, err)
					return
				}
			}
		}
	}
}

func runBondedClient(ctx context.Context, serverPorts []uint16) {
	// Create bonding group for backup redundancy
	options := map[string]string{
		"blocking":  "0",
		"transtype": "live",
		"latency":   "200",
	}

	group := srtgo.NewSrtGroup(srtgo.GroupTypeBackup, options)
	if group == nil {
		log.Printf("Client: Failed to create bonding group")
		return
	}
	defer group.Close()

	log.Printf("Client: Created backup bonding group")

	// Prepare endpoints for all servers
	var configs []*srtgo.SrtGroupConfig
	for i, port := range serverPorts {
		peerAddr := &net.UDPAddr{
			IP:   net.ParseIP("127.0.0.1"),
			Port: int(port),
		}

		config, err := srtgo.PrepareEndpoint(nil, peerAddr, uint16(100+i*10), nil)
		if err != nil {
			log.Printf("Client: Failed to prepare endpoint for port %d: %v", port, err)
			continue
		}

		configs = append(configs, config)
		log.Printf("Client: Prepared endpoint for 127.0.0.1:%d with weight %d", port, 100+i*10)
	}

	// Connect to all endpoints as a bonded group
	err := group.ConnectGroup(configs)
	if err != nil {
		log.Printf("Client: Failed to connect group: %v", err)
		return
	}

	log.Printf("Client: Successfully connected bonded group")

	// Monitor group health
	go monitorGroupHealth(ctx, group)

	// Send data through the bonded connection
	data := make([]byte, 1316)
	for i := range data {
		data[i] = byte(i % 256)
	}

	readBuffer := make([]byte, len(data))
	packetsSent := 0
	packetsReceived := 0

	ticker := time.NewTicker(50 * time.Millisecond) // 20 packets/second
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Printf("Client: Shutting down, sent %d packets, received %d packets", packetsSent, packetsReceived)
			return
		case <-ticker.C:
			// Send data
			_, err := group.Write(data)
			if err != nil {
				log.Printf("Client: Write error: %v", err)
				continue
			}
			packetsSent++

			// Try to read response
			group.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
			n, err := group.Read(readBuffer)
			if err != nil {
				if netErr, ok := err.(interface{ Timeout() bool }); ok && netErr.Timeout() {
					continue
				}
				log.Printf("Client: Read error: %v", err)
				continue
			}

			if n > 0 {
				packetsReceived++
				if packetsReceived%50 == 0 {
					log.Printf("Client: Sent %d, received %d packets", packetsSent, packetsReceived)
				}
			}
		}
	}
}

func monitorGroupHealth(ctx context.Context, group *srtgo.SrtGroup) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			health, err := group.GetGroupHealth()
			if err != nil {
				log.Printf("Health Monitor: Error getting group health: %v", err)
				continue
			}

			log.Printf("Health Monitor: Total=%d, Active=%d, Pending=%d, Broken=%d, Healthy=%v",
				health.TotalMembers, health.ActiveMembers, health.PendingMembers,
				health.BrokenMembers, health.IsHealthy)

			// Log details about each member
			for i, member := range health.Members {
				log.Printf("  Member %d: Socket=%d, State=%d, Weight=%d, Result=%d",
					i, member.SocketID, member.MemberState, member.Weight, member.Result)
			}
		}
	}
}
