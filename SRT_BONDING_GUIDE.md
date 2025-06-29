# SRT Bonding Implementation Guide

This document describes the SRT bonding (socket groups) implementation added to srtgo, which provides redundancy and load balancing capabilities for SRT connections.

## Overview

SRT bonding allows multiple network paths to be used simultaneously for:
- **Redundancy**: Backup connections that take over if the primary fails
- **Load Distribution**: Broadcasting data across multiple connections
- **Improved Reliability**: Automatic failover and recovery

## Features Implemented

### Core Group Management
- `SrtGroup` struct for managing bonded connections
- Group creation with different types (Backup, Broadcast)
- Group member management and monitoring
- Automatic cleanup and resource management

### Group Types
- **GroupTypeBackup**: Provides redundancy with automatic failover
- **GroupTypeBroadcast**: Sends data to all group members simultaneously
- **GroupTypeUndefined**: Default/unspecified group type

### Connection Management
- `ConnectGroup()`: Connect to multiple endpoints as a bonded group
- `PrepareEndpoint()`: Configure individual endpoints with weights and options
- `AddMember()` / `RemoveMember()`: Dynamic group membership management

### I/O Operations
- `Read()` / `Write()`: Standard I/O operations on bonded groups
- `ReadWithMsgCtrl()` / `WriteWithMsgCtrl()`: Advanced I/O with message control
- Automatic load balancing and redundancy handling

### Configuration and Options
- Socket option management for groups
- Weight-based load distribution
- Custom configuration per endpoint
- Support for all standard SRT socket options

### Monitoring and Statistics
- Group health monitoring
- Member status tracking (Idle, Pending, Running, Broken)
- Group-level statistics
- Real-time health checks

## API Reference

### Creating a Bonded Group

```go
// Initialize SRT
srtgo.InitSRT()
defer srtgo.CleanupSRT()

// Create a backup group for redundancy
options := map[string]string{
    "blocking":  "0",
    "transtype": "live",
    "latency":   "200",
}

group := srtgo.NewSrtGroup(srtgo.GroupTypeBackup, options)
defer group.Close()
```

### Connecting to Multiple Endpoints

```go
// Prepare endpoints
var configs []*srtgo.SrtGroupConfig

// Primary endpoint
primary, _ := srtgo.PrepareEndpoint(nil, &net.UDPAddr{
    IP: net.ParseIP("192.168.1.100"), Port: 9999,
}, 100, nil)

// Backup endpoint  
backup, _ := srtgo.PrepareEndpoint(nil, &net.UDPAddr{
    IP: net.ParseIP("192.168.1.101"), Port: 9999,
}, 50, nil)

configs = append(configs, primary, backup)

// Connect as bonded group
err := group.ConnectGroup(configs)
```

### Using the Bonded Connection

```go
// Send data (automatically distributed based on group type)
data := []byte("Hello, bonded world!")
n, err := group.Write(data)

// Receive data (from any available member)
buffer := make([]byte, 1500)
n, err := group.Read(buffer)
```

### Monitoring Group Health

```go
// Check overall health
healthy, err := group.IsHealthy()

// Get detailed health information
health, err := group.GetGroupHealth()
fmt.Printf("Active members: %d/%d\n", health.ActiveMembers, health.TotalMembers)

// Monitor individual members
members, err := group.GetGroupData()
for _, member := range members {
    fmt.Printf("Member %d: State=%d, Weight=%d\n", 
        member.SocketID, member.MemberState, member.Weight)
}
```

## Examples

### Redundancy Example
See `examples/bonding-redundancy/main.go` for a complete example showing:
- Multiple server endpoints
- Backup group configuration
- Automatic failover handling
- Health monitoring

### Load Distribution Example  
See `examples/bonding-balancing/main.go` for a complete example showing:
- Broadcast group for load distribution
- Weight-based traffic distribution
- Performance monitoring
- High-throughput scenarios

## Configuration Options

### Group-Level Options
All standard SRT socket options can be applied to groups:
- `latency`: End-to-end latency
- `rcvbuf` / `sndbuf`: Buffer sizes
- `maxbw`: Maximum bandwidth
- `transtype`: Transport type (live/file)

### Endpoint-Specific Options
- **Weight**: Relative priority/capacity (higher = more traffic)
- **Source Address**: Local binding address
- **Custom Config**: Per-endpoint socket options

## Best Practices

### For Redundancy (Backup Groups)
1. Use different network paths for endpoints
2. Set appropriate weights (primary=100, backup=50)
3. Monitor member health regularly
4. Handle failover gracefully in application logic

### For Load Distribution (Broadcast Groups)
1. Ensure all endpoints can handle the traffic
2. Use weights to balance load based on capacity
3. Monitor bandwidth utilization
4. Consider network topology and latency

### General Guidelines
1. Always check group health before critical operations
2. Handle member failures gracefully
3. Use appropriate buffer sizes for your use case
4. Monitor statistics for performance optimization
5. Test failover scenarios thoroughly

## Troubleshooting

### Common Issues

**Group Creation Fails**
- Ensure SRT library version 1.4.0+ is installed
- Check that bonding is enabled in SRT build
- Verify proper initialization with `srtgo.InitSRT()`

**Connection Failures**
- Verify endpoint addresses are reachable
- Check firewall and network configuration
- Ensure SRT ports are available
- Validate socket options compatibility

**Performance Issues**
- Monitor group health and member status
- Check network bandwidth and latency
- Adjust buffer sizes and latency settings
- Verify weight distribution is appropriate

### Debugging

Enable SRT logging for detailed information:
```go
srtgo.SrtSetLogLevel(srtgo.LogLevelDebug)
srtgo.SrtSetLogHandler(func(level srtgo.SrtLogLevel, file string, line int, area, message string) {
    fmt.Printf("[SRT %s] %s:%d %s: %s\n", level, file, line, area, message)
})
```

## Limitations

1. **SRT Version**: Requires libsrt 1.4.0 or later with bonding support
2. **Group Types**: Limited to Backup and Broadcast (no Balancing type in current SRT)
3. **Platform Support**: Depends on underlying SRT library capabilities
4. **Configuration**: Some advanced bonding features may require newer SRT versions

## Future Enhancements

Potential improvements for future versions:
- Support for additional group types as they become available
- Enhanced load balancing algorithms
- Automatic endpoint discovery
- Advanced health checking and recovery
- Integration with network monitoring tools

## Testing

Run the bonding tests:
```bash
go test -run=TestSrtGroup -v
```

Run the examples:
```bash
go run examples/bonding-redundancy/main.go
go run examples/bonding-balancing/main.go
```

## Conclusion

The SRT bonding implementation in srtgo provides robust redundancy and load distribution capabilities, making it suitable for mission-critical streaming applications that require high availability and performance. The API is designed to be intuitive while providing access to advanced SRT bonding features.
