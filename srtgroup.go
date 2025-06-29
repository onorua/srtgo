package srtgo

/*
#cgo LDFLAGS: -lsrt
#include <srt/srt.h>
#include <stdlib.h>
*/
import "C"

import (
	"errors"
	"fmt"
	"net"
	"runtime"
	"syscall"
	"time"
	"unsafe"
)

// SRT Group Types
const (
	GroupTypeUndefined = C.SRT_GTYPE_UNDEFINED
	GroupTypeBroadcast = C.SRT_GTYPE_BROADCAST
	GroupTypeBackup    = C.SRT_GTYPE_BACKUP
)

// SRT Member Status
const (
	MemberStatusIdle     = C.SRT_GST_IDLE
	MemberStatusPending  = C.SRT_GST_PENDING
	MemberStatusRunning  = C.SRT_GST_RUNNING
	MemberStatusBroken   = C.SRT_GST_BROKEN
)

// SrtGroup represents an SRT socket group for bonding
type SrtGroup struct {
	group       C.SRTSOCKET
	groupType   int
	blocking    bool
	pd          *pollDesc
	options     map[string]string
	pollTimeout int64
}

// SrtGroupMemberData represents information about a group member
type SrtGroupMemberData struct {
	SocketID     C.SRTSOCKET
	PeerAddr     *net.UDPAddr
	SocketState  int
	Weight       uint16
	MemberState  int
	Result       int
}

// SrtGroupConfig represents configuration for group connections
type SrtGroupConfig struct {
	SourceAddr *net.UDPAddr
	PeerAddr   *net.UDPAddr
	Weight     uint16
	Config     *SrtSocketConfig
	ErrorCode  int
	Token      int
}

// SrtSocketConfig represents socket configuration options
type SrtSocketConfig struct {
	handle *C.struct_SRT_SocketOptionObject
}

// NewSrtGroup creates a new SRT group for bonding
func NewSrtGroup(groupType int, options map[string]string) *SrtGroup {
	g := &SrtGroup{
		groupType:   groupType,
		options:     options,
		pollTimeout: -1,
	}

	g.group = C.srt_create_group(C.SRT_GROUP_TYPE(groupType))
	if g.group == SRT_INVALID_SOCK {
		return nil
	}

	// Check for blocking mode
	if val, exists := options["blocking"]; exists && val != "0" {
		g.blocking = true
	}

	if !g.blocking {
		g.pd = pollDescInit(g.group)
	}

	// Set finalizer for cleanup
	finalizer := func(obj interface{}) {
		gf := obj.(*SrtGroup)
		gf.Close()
		if gf.pd != nil {
			gf.pd.release()
		}
	}
	runtime.SetFinalizer(g, finalizer)

	return g
}

// GetGroupSocket returns the underlying group socket ID
func (g *SrtGroup) GetGroupSocket() C.SRTSOCKET {
	return g.group
}

// Close closes the SRT group
func (g *SrtGroup) Close() error {
	if g.group != SRT_INVALID_SOCK {
		res := C.srt_close(g.group)
		g.group = SRT_INVALID_SOCK
		
		if !g.blocking && g.pd != nil {
			g.pd.close()
		}
		
		if res == SRT_ERROR {
			return srtGetAndClearErrorThreadSafe()
		}
	}
	return nil
}

// GetGroupOf returns the group ID that a socket belongs to
func GetGroupOf(socket *SrtSocket) (C.SRTSOCKET, error) {
	groupID := C.srt_groupof(socket.socket)
	if groupID == SRT_INVALID_SOCK {
		return SRT_INVALID_SOCK, srtGetAndClearErrorThreadSafe()
	}
	return groupID, nil
}

// GetGroupData retrieves information about group members
func (g *SrtGroup) GetGroupData() ([]SrtGroupMemberData, error) {
	// First call to get the required size
	var size C.size_t = 0
	res := C.srt_group_data(g.group, nil, &size)
	if res == SRT_ERROR {
		return nil, srtGetAndClearErrorThreadSafe()
	}

	if size == 0 {
		return []SrtGroupMemberData{}, nil
	}

	// Allocate buffer for group data
	count := int(size) / int(unsafe.Sizeof(C.SRT_SOCKGROUPDATA{}))
	cData := make([]C.SRT_SOCKGROUPDATA, count)
	
	res = C.srt_group_data(g.group, &cData[0], &size)
	if res == SRT_ERROR {
		return nil, srtGetAndClearErrorThreadSafe()
	}

	// Convert C data to Go structs
	members := make([]SrtGroupMemberData, count)
	for i := 0; i < count; i++ {
		members[i] = SrtGroupMemberData{
			SocketID:    cData[i].id,
			Weight:      uint16(cData[i].weight),
			SocketState: int(cData[i].sockstate),
			MemberState: int(cData[i].memberstate),
			Result:      int(cData[i].result),
		}

		// Convert peer address
		if addr, err := udpAddrFromSockaddr((*syscall.RawSockaddrAny)(unsafe.Pointer(&cData[i].peeraddr))); err == nil {
			members[i].PeerAddr = addr
		}
	}

	return members, nil
}

// CreateSocketConfig creates a new socket configuration object
func CreateSocketConfig() *SrtSocketConfig {
	config := &SrtSocketConfig{
		handle: C.srt_create_config(),
	}
	
	if config.handle == nil {
		return nil
	}

	// Set finalizer for cleanup
	runtime.SetFinalizer(config, (*SrtSocketConfig).finalize)
	return config
}

// finalize cleans up the socket configuration
func (c *SrtSocketConfig) finalize() {
	if c.handle != nil {
		C.srt_delete_config(c.handle)
		c.handle = nil
	}
}

// AddOption adds a socket option to the configuration
func (c *SrtSocketConfig) AddOption(option int, value interface{}) error {
	if c.handle == nil {
		return fmt.Errorf("invalid configuration object")
	}

	var data unsafe.Pointer
	var size int

	switch v := value.(type) {
	case int32:
		data = unsafe.Pointer(&v)
		size = int(unsafe.Sizeof(v))
	case int64:
		data = unsafe.Pointer(&v)
		size = int(unsafe.Sizeof(v))
	case string:
		cstr := C.CString(v)
		defer C.free(unsafe.Pointer(cstr))
		data = unsafe.Pointer(cstr)
		size = len(v)
	case bool:
		var val C.char
		if v {
			val = 1
		} else {
			val = 0
		}
		data = unsafe.Pointer(&val)
		size = int(unsafe.Sizeof(val))
	default:
		return fmt.Errorf("unsupported option type: %T", value)
	}

	res := C.srt_config_add(c.handle, C.SRT_SOCKOPT(option), data, C.int(size))
	if res == SRT_ERROR {
		return srtGetAndClearErrorThreadSafe()
	}

	return nil
}

// PrepareEndpoint prepares an endpoint configuration for group connection
func PrepareEndpoint(sourceAddr, peerAddr *net.UDPAddr, weight uint16, config *SrtSocketConfig) (*SrtGroupConfig, error) {
	var srcSockaddr, peerSockaddr *C.struct_sockaddr
	var addrLen C.int

	// Convert source address if provided
	if sourceAddr != nil {
		srcSa, srcLen, err := CreateAddrInet(sourceAddr.IP.String(), uint16(sourceAddr.Port))
		if err != nil {
			return nil, fmt.Errorf("failed to create source address: %w", err)
		}
		srcSockaddr = srcSa
		addrLen = C.int(srcLen)
	}

	// Convert peer address
	peerSa, peerLen, err := CreateAddrInet(peerAddr.IP.String(), uint16(peerAddr.Port))
	if err != nil {
		return nil, fmt.Errorf("failed to create peer address: %w", err)
	}
	peerSockaddr = peerSa
	if addrLen == 0 {
		addrLen = C.int(peerLen)
	}

	// Prepare endpoint
	cConfig := C.srt_prepare_endpoint(srcSockaddr, peerSockaddr, addrLen)
	
	// Create Go configuration
	groupConfig := &SrtGroupConfig{
		SourceAddr: sourceAddr,
		PeerAddr:   peerAddr,
		Weight:     weight,
		ErrorCode:  int(cConfig.errorcode),
		Token:      int(cConfig.token),
	}

	// Copy the config if provided
	if config != nil {
		groupConfig.Config = config
	}

	return groupConfig, nil
}

// SetReadDeadline sets the read deadline for the group
func (g *SrtGroup) SetReadDeadline(deadline time.Time) {
	if g.pd != nil {
		g.pd.setDeadline(deadline, ModeRead)
	}
}

// SetWriteDeadline sets the write deadline for the group
func (g *SrtGroup) SetWriteDeadline(deadline time.Time) {
	if g.pd != nil {
		g.pd.setDeadline(deadline, ModeWrite)
	}
}

// ConnectGroup connects to multiple endpoints as a bonded group
func (g *SrtGroup) ConnectGroup(configs []*SrtGroupConfig) error {
	if len(configs) == 0 {
		return fmt.Errorf("no endpoints provided")
	}

	// Convert Go configs to C configs
	cConfigs := make([]C.SRT_SOCKGROUPCONFIG, len(configs))

	for i, config := range configs {
		// Convert source address
		if config.SourceAddr != nil {
			srcSa, _, err := CreateAddrInet(config.SourceAddr.IP.String(), uint16(config.SourceAddr.Port))
			if err != nil {
				return fmt.Errorf("failed to convert source address %d: %w", i, err)
			}
			// Copy sockaddr to storage
			C.memcpy(unsafe.Pointer(&cConfigs[i].srcaddr), unsafe.Pointer(srcSa), C.size_t(unsafe.Sizeof(*srcSa)))
		}

		// Convert peer address
		peerSa, _, err := CreateAddrInet(config.PeerAddr.IP.String(), uint16(config.PeerAddr.Port))
		if err != nil {
			return fmt.Errorf("failed to convert peer address %d: %w", i, err)
		}
		// Copy sockaddr to storage
		C.memcpy(unsafe.Pointer(&cConfigs[i].peeraddr), unsafe.Pointer(peerSa), C.size_t(unsafe.Sizeof(*peerSa)))

		// Set other fields
		cConfigs[i].weight = C.uint16_t(config.Weight)
		cConfigs[i].errorcode = C.int(config.ErrorCode)
		cConfigs[i].token = C.int(config.Token)

		if config.Config != nil {
			cConfigs[i].config = config.Config.handle
		}
	}

	// Perform group connection
	res := C.srt_connect_group(g.group, &cConfigs[0], C.int(len(cConfigs)))
	if res == SRT_ERROR {
		return srtGetAndClearErrorThreadSafe()
	}

	// Wait for connection if non-blocking
	if !g.blocking {
		if err := g.pd.wait(ModeWrite); err != nil {
			return err
		}
	}

	// Update configs with results
	for i := range configs {
		configs[i].ErrorCode = int(cConfigs[i].errorcode)
		configs[i].Token = int(cConfigs[i].token)
	}

	return nil
}

// AddMember adds a new member to an existing group
func (g *SrtGroup) AddMember(config *SrtGroupConfig) (*SrtSocket, error) {
	// Create a new socket
	socket := C.srt_create_socket()
	if socket == SRT_INVALID_SOCK {
		return nil, srtGetAndClearErrorThreadSafe()
	}

	// Create SrtSocket wrapper
	srtSocket := &SrtSocket{
		socket:      socket,
		blocking:    g.blocking,
		options:     g.options,
		pollTimeout: g.pollTimeout,
	}

	if !g.blocking {
		srtSocket.pd = pollDescInit(socket)
	}

	// Set socket options if config provided
	if config.Config != nil {
		// Apply configuration options
		// This would need to be implemented based on the specific options
	}

	// Connect the socket to the peer
	peerSa, peerLen, err := CreateAddrInet(config.PeerAddr.IP.String(), uint16(config.PeerAddr.Port))
	if err != nil {
		C.srt_close(socket)
		return nil, fmt.Errorf("failed to create peer address: %w", err)
	}

	res := C.srt_connect(socket, peerSa, C.int(peerLen))
	if res == SRT_ERROR {
		C.srt_close(socket)
		return nil, srtGetAndClearErrorThreadSafe()
	}

	// Wait for connection if non-blocking
	if !g.blocking && srtSocket.pd != nil {
		if err := srtSocket.pd.wait(ModeWrite); err != nil {
			C.srt_close(socket)
			return nil, err
		}
	}

	return srtSocket, nil
}

// RemoveMember removes a member from the group
func (g *SrtGroup) RemoveMember(socket *SrtSocket) error {
	// Close the socket, which should automatically remove it from the group
	socket.Close()
	return nil
}

// GetGroupType returns the type of the group
func (g *SrtGroup) GetGroupType() int {
	return g.groupType
}

// IsBlocking returns whether the group is in blocking mode
func (g *SrtGroup) IsBlocking() bool {
	return g.blocking
}

// Read data from the SRT group (receives from any available member)
func (g *SrtGroup) Read(b []byte) (n int, err error) {
	// Fast path: try reading immediately
	n, err = srtRecvMsg2Impl(g.group, b, nil)

	// If successful or blocking mode, return immediately
	if err == nil || g.blocking || !errors.Is(err, error(EAsyncRCV)) {
		return
	}

	// Non-blocking mode: wait for data to be available
	if !g.blocking {
		g.pd.reset(ModeRead)
		if waitErr := g.pd.wait(ModeRead); waitErr != nil {
			return 0, waitErr
		}
		// Try reading again after waiting
		n, err = srtRecvMsg2Impl(g.group, b, nil)
	}

	return
}

// Write data to the SRT group (sends to all members based on group type)
func (g *SrtGroup) Write(b []byte) (n int, err error) {
	// Fast path: try writing immediately
	n, err = srtSendMsg2Impl(g.group, b, nil)

	// If successful or blocking mode, return immediately
	if err == nil || g.blocking || !errors.Is(err, error(EAsyncSND)) {
		return
	}

	// Non-blocking mode: wait for socket to be ready for writing
	if !g.blocking {
		g.pd.reset(ModeWrite)
		if waitErr := g.pd.wait(ModeWrite); waitErr != nil {
			return 0, waitErr
		}
		// Try writing again after waiting
		n, err = srtSendMsg2Impl(g.group, b, nil)
	}

	return
}

// ReadWithMsgCtrl reads data with message control information
func (g *SrtGroup) ReadWithMsgCtrl(b []byte, msgctrl *C.SRT_MSGCTRL) (n int, err error) {
	// Fast path: try reading immediately
	n, err = srtRecvMsg2Impl(g.group, b, msgctrl)

	// If successful or blocking mode, return immediately
	if err == nil || g.blocking || !errors.Is(err, error(EAsyncRCV)) {
		return
	}

	// Non-blocking mode: wait for data to be available
	if !g.blocking {
		g.pd.reset(ModeRead)
		if waitErr := g.pd.wait(ModeRead); waitErr != nil {
			return 0, waitErr
		}
		// Try reading again after waiting
		n, err = srtRecvMsg2Impl(g.group, b, msgctrl)
	}

	return
}

// WriteWithMsgCtrl writes data with message control information
func (g *SrtGroup) WriteWithMsgCtrl(b []byte, msgctrl *C.SRT_MSGCTRL) (n int, err error) {
	// Fast path: try writing immediately
	n, err = srtSendMsg2Impl(g.group, b, msgctrl)

	// If successful or blocking mode, return immediately
	if err == nil || g.blocking || !errors.Is(err, error(EAsyncSND)) {
		return
	}

	// Non-blocking mode: wait for socket to be ready for writing
	if !g.blocking {
		g.pd.reset(ModeWrite)
		if waitErr := g.pd.wait(ModeWrite); waitErr != nil {
			return 0, waitErr
		}
		// Try writing again after waiting
		n, err = srtSendMsg2Impl(g.group, b, msgctrl)
	}

	return
}

// SetSockOpt sets a socket option on the group
func (g *SrtGroup) SetSockOpt(opt int, data unsafe.Pointer, size int) error {
	res := C.srt_setsockopt(g.group, 0, C.SRT_SOCKOPT(opt), data, C.int(size))
	if res == -1 {
		return fmt.Errorf("Error calling srt_setsockopt on group: %w", srtGetAndClearErrorThreadSafe())
	}
	return nil
}

// GetSockOpt gets a socket option from the group
func (g *SrtGroup) GetSockOpt(opt int, data unsafe.Pointer, size *int) error {
	res := C.srt_getsockopt(g.group, 0, C.SRT_SOCKOPT(opt), data, (*C.int)(unsafe.Pointer(size)))
	if res == -1 {
		return fmt.Errorf("Error calling srt_getsockopt on group: %w", srtGetAndClearErrorThreadSafe())
	}
	return nil
}

// SetSockOptInt sets an integer socket option on the group
func (g *SrtGroup) SetSockOptInt(opt int, value int32) error {
	return g.SetSockOpt(opt, unsafe.Pointer(&value), int(unsafe.Sizeof(value)))
}

// GetSockOptInt gets an integer socket option from the group
func (g *SrtGroup) GetSockOptInt(opt int) (int32, error) {
	var value int32
	size := int(unsafe.Sizeof(value))
	err := g.GetSockOpt(opt, unsafe.Pointer(&value), &size)
	return value, err
}

// SetSockOptInt64 sets a 64-bit integer socket option on the group
func (g *SrtGroup) SetSockOptInt64(opt int, value int64) error {
	return g.SetSockOpt(opt, unsafe.Pointer(&value), int(unsafe.Sizeof(value)))
}

// GetSockOptInt64 gets a 64-bit integer socket option from the group
func (g *SrtGroup) GetSockOptInt64(opt int) (int64, error) {
	var value int64
	size := int(unsafe.Sizeof(value))
	err := g.GetSockOpt(opt, unsafe.Pointer(&value), &size)
	return value, err
}

// SetSockOptString sets a string socket option on the group
func (g *SrtGroup) SetSockOptString(opt int, value string) error {
	return g.SetSockOpt(opt, unsafe.Pointer(&[]byte(value)[0]), len(value))
}

// GetSockOptString gets a string socket option from the group
func (g *SrtGroup) GetSockOptString(opt int, maxLen int) (string, error) {
	buf := make([]byte, maxLen)
	size := maxLen
	err := g.GetSockOpt(opt, unsafe.Pointer(&buf[0]), &size)
	if err != nil {
		return "", err
	}
	return string(buf[:size]), nil
}

// SetSockOptBool sets a boolean socket option on the group
func (g *SrtGroup) SetSockOptBool(opt int, value bool) error {
	var val C.char
	if value {
		val = 1
	} else {
		val = 0
	}
	return g.SetSockOpt(opt, unsafe.Pointer(&val), int(unsafe.Sizeof(val)))
}

// GetSockOptBool gets a boolean socket option from the group
func (g *SrtGroup) GetSockOptBool(opt int) (bool, error) {
	var value C.char
	size := int(unsafe.Sizeof(value))
	err := g.GetSockOpt(opt, unsafe.Pointer(&value), &size)
	return value != 0, err
}

// SetGroupWeight sets the weight for a specific member socket
func (g *SrtGroup) SetGroupWeight(socket *SrtSocket, weight uint16) error {
	// Weight is typically set during connection setup via SrtGroupConfig
	// For existing connections, this would require SRT library support
	// For now, we'll return an informative error
	return fmt.Errorf("setting weight on existing group members is not supported - set weight during connection")
}

// ApplyGroupOptions applies options from the options map to the group
func (g *SrtGroup) ApplyGroupOptions() error {
	return setSocketOptions(g.group, bindingPre, g.options)
}

// Stats retrieves statistics for the group
func (g *SrtGroup) Stats() (*SrtStats, error) {
	var stats C.SRT_TRACEBSTATS = C.SRT_TRACEBSTATS{}
	var b C.int = 1
	if C.srt_bstats(g.group, &stats, b) == SRT_ERROR {
		return nil, fmt.Errorf("Error getting group stats: %w", srtGetAndClearErrorThreadSafe())
	}

	return newSrtStats(&stats), nil
}

// GetGroupState returns the current state of the group
func (g *SrtGroup) GetGroupState() (int, error) {
	state := C.srt_getsockstate(g.group)
	if state == C.SRTS_NONEXIST {
		return int(state), fmt.Errorf("group does not exist")
	}
	return int(state), nil
}

// GetMemberCount returns the number of active members in the group
func (g *SrtGroup) GetMemberCount() (int, error) {
	members, err := g.GetGroupData()
	if err != nil {
		return 0, err
	}
	return len(members), nil
}

// GetActiveMemberCount returns the number of active (running) members
func (g *SrtGroup) GetActiveMemberCount() (int, error) {
	members, err := g.GetGroupData()
	if err != nil {
		return 0, err
	}

	activeCount := 0
	for _, member := range members {
		if member.MemberState == MemberStatusRunning {
			activeCount++
		}
	}
	return activeCount, nil
}

// GetMembersByState returns members filtered by their state
func (g *SrtGroup) GetMembersByState(state int) ([]SrtGroupMemberData, error) {
	members, err := g.GetGroupData()
	if err != nil {
		return nil, err
	}

	var filtered []SrtGroupMemberData
	for _, member := range members {
		if member.MemberState == state {
			filtered = append(filtered, member)
		}
	}
	return filtered, nil
}

// IsHealthy checks if the group has at least one active member
func (g *SrtGroup) IsHealthy() (bool, error) {
	activeCount, err := g.GetActiveMemberCount()
	if err != nil {
		return false, err
	}
	return activeCount > 0, nil
}

// GetGroupHealth returns detailed health information about the group
func (g *SrtGroup) GetGroupHealth() (*SrtGroupHealth, error) {
	members, err := g.GetGroupData()
	if err != nil {
		return nil, err
	}

	health := &SrtGroupHealth{
		TotalMembers:   len(members),
		ActiveMembers:  0,
		PendingMembers: 0,
		BrokenMembers:  0,
		IdleMembers:    0,
		Members:        members,
	}

	for _, member := range members {
		switch member.MemberState {
		case MemberStatusRunning:
			health.ActiveMembers++
		case MemberStatusPending:
			health.PendingMembers++
		case MemberStatusBroken:
			health.BrokenMembers++
		case MemberStatusIdle:
			health.IdleMembers++
		}
	}

	health.IsHealthy = health.ActiveMembers > 0
	return health, nil
}

// SrtGroupHealth represents the health status of a group
type SrtGroupHealth struct {
	TotalMembers   int
	ActiveMembers  int
	PendingMembers int
	BrokenMembers  int
	IdleMembers    int
	IsHealthy      bool
	Members        []SrtGroupMemberData
}
