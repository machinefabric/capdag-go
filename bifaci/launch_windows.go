//go:build windows

package bifaci

import (
	"fmt"
	"os/exec"
	"sync"
	"syscall"
	"unsafe"
)

// ownProcessGroup starts cmd's process in a process group of its own,
// keeping every creation flag already set.
func ownProcessGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= syscall.CREATE_NEW_PROCESS_GROUP
}

var (
	jobKernel32                  = syscall.NewLazyDLL("kernel32.dll")
	procCreateJobObjectW         = jobKernel32.NewProc("CreateJobObjectW")
	procSetInformationJobObject  = jobKernel32.NewProc("SetInformationJobObject")
	procAssignProcessToJobObject = jobKernel32.NewProc("AssignProcessToJobObject")
)

const (
	jobObjectLimitKillOnJobClose      = 0x00002000
	jobObjectExtendedLimitInformation = 9
	processSetQuota                   = 0x0100
	processTerminate                  = 0x0001
)

type jobBasicLimits struct {
	PerProcessUserTimeLimit int64
	PerJobUserTimeLimit     int64
	LimitFlags              uint32
	MinimumWorkingSetSize   uintptr
	MaximumWorkingSetSize   uintptr
	ActiveProcessLimit      uint32
	Affinity                uintptr
	PriorityClass           uint32
	SchedulingClass         uint32
}

type jobIoCounters struct {
	ReadOperationCount  uint64
	WriteOperationCount uint64
	OtherOperationCount uint64
	ReadTransferCount   uint64
	WriteTransferCount  uint64
	OtherTransferCount  uint64
}

type jobExtendedLimits struct {
	BasicLimitInformation jobBasicLimits
	IoInfo                jobIoCounters
	ProcessMemoryLimit    uintptr
	JobMemoryLimit        uintptr
	PeakProcessMemoryUsed uintptr
	PeakJobMemoryUsed     uintptr
}

var (
	hostJobOnce sync.Once
	hostJob     syscall.Handle
	hostJobErr  error
)

// theHostJob is the job object every cartridge of this process is in: made
// on first use, and never closed by this process.
func theHostJob() (syscall.Handle, error) {
	hostJobOnce.Do(func() { hostJob, hostJobErr = newJob() })
	return hostJob, hostJobErr
}

// newJob is a job object made with JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: when its
// last handle closes, every process in it ends.
func newJob() (syscall.Handle, error) {
	job, _, err := procCreateJobObjectW.Call(0, 0)
	if job == 0 {
		return 0, fmt.Errorf("a job object, which ends cartridges with their host, could not be made: %v", err)
	}
	var limits jobExtendedLimits
	limits.BasicLimitInformation.LimitFlags = jobObjectLimitKillOnJobClose
	set, _, err := procSetInformationJobObject.Call(
		job, jobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&limits)), unsafe.Sizeof(limits),
	)
	if set == 0 {
		_ = syscall.CloseHandle(syscall.Handle(job))
		return 0, fmt.Errorf("a job object could not be made to end the cartridges in it: %v", err)
	}
	return syscall.Handle(job), nil
}

var (
	ownJobsMu sync.Mutex
	// ownJobs is the job object of each cartridge that has not been ended, by its
	// process id. It is nested in the host's, and holds what the cartridge leaves
	// running too.
	ownJobs = make(map[int]syscall.Handle)
)

// startCartridge starts cmd and puts its process in the host's job object, and in
// one of its own nested in it; a cartridge that cannot be put there is stopped, and
// the start fails.
func startCartridge(cmd *exec.Cmd) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	if err := assignToJobs(cmd.Process.Pid); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return err
	}
	return nil
}

func assignToJobs(pid int) error {
	host, err := theHostJob()
	if err != nil {
		return err
	}
	process, err := syscall.OpenProcess(processSetQuota|processTerminate, false, uint32(pid))
	if err != nil {
		return fmt.Errorf("the cartridge (pid %d) could not be opened to put it in its job objects: %w", pid, err)
	}
	defer syscall.CloseHandle(process)
	own, err := newJob()
	if err != nil {
		return err
	}
	// The host's first: a job object is nested in the one its process is in.
	for _, job := range []syscall.Handle{host, own} {
		if assigned, _, err := procAssignProcessToJobObject.Call(uintptr(job), uintptr(process)); assigned == 0 {
			_ = syscall.CloseHandle(own)
			return fmt.Errorf("the cartridge could not be put in a job object, which ends it with its host and what it leaves with it: %v", err)
		}
	}
	ownJobsMu.Lock()
	defer ownJobsMu.Unlock()
	ownJobs[pid] = own
	return nil
}

// endGroup ends what is left of a cartridge, by the process id it was started
// with: closing the job object of its own ends every process in it.
func endGroup(pid int) {
	ownJobsMu.Lock()
	own, held := ownJobs[pid]
	delete(ownJobs, pid)
	ownJobsMu.Unlock()
	if held {
		_ = syscall.CloseHandle(own)
	}
}
