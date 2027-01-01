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
// on first use with JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, never closed by this
// process.
func theHostJob() (syscall.Handle, error) {
	hostJobOnce.Do(func() {
		job, _, err := procCreateJobObjectW.Call(0, 0)
		if job == 0 {
			hostJobErr = fmt.Errorf("the host's job object, which ends its cartridges with it, could not be made: %v", err)
			return
		}
		var limits jobExtendedLimits
		limits.BasicLimitInformation.LimitFlags = jobObjectLimitKillOnJobClose
		set, _, err := procSetInformationJobObject.Call(
			job, jobObjectExtendedLimitInformation,
			uintptr(unsafe.Pointer(&limits)), unsafe.Sizeof(limits),
		)
		if set == 0 {
			hostJobErr = fmt.Errorf("the host's job object could not be made to end its cartridges with it: %v", err)
			return
		}
		hostJob = syscall.Handle(job)
	})
	return hostJob, hostJobErr
}

// startCartridge starts cmd and puts its process in the host's job object;
// a cartridge that cannot be put there is stopped, and the start fails.
func startCartridge(cmd *exec.Cmd) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	if err := assignToHostJob(cmd.Process.Pid); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return err
	}
	return nil
}

func assignToHostJob(pid int) error {
	job, err := theHostJob()
	if err != nil {
		return err
	}
	process, err := syscall.OpenProcess(processSetQuota|processTerminate, false, uint32(pid))
	if err != nil {
		return fmt.Errorf("the cartridge (pid %d) could not be opened to put it in the host's job object: %w", pid, err)
	}
	defer syscall.CloseHandle(process)
	assigned, _, err := procAssignProcessToJobObject.Call(uintptr(job), uintptr(process))
	if assigned == 0 {
		return fmt.Errorf("the cartridge could not be put in the host's job object, which ends it with the host: %v", err)
	}
	return nil
}

// endGroup does nothing here: Windows ends no group of processes by its leader.
// What a cartridge left is in this host's job object, and ends with this host;
// until then nothing waits for it.
func endGroup(int) {}
