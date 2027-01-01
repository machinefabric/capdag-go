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
	procThread32First            = jobKernel32.NewProc("Thread32First")
	procThread32Next             = jobKernel32.NewProc("Thread32Next")
	procOpenThread               = jobKernel32.NewProc("OpenThread")
	procResumeThread             = jobKernel32.NewProc("ResumeThread")
)

const (
	jobObjectLimitKillOnJobClose      = 0x00002000
	jobObjectExtendedLimitInformation = 9
	processSetQuota                   = 0x0100
	processTerminate                  = 0x0001
	createSuspended                   = 0x00000004
	threadSuspendResume               = 0x0002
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

// putInJobs is assignToJobs; a test has it take long.
var putInJobs = assignToJobs

// startCartridge starts cmd and puts its process in the host's job object, and in
// one of its own nested in it. The process is made suspended, and begins only then:
// what it starts as its first act is in them too. A cartridge that cannot be put
// there is stopped, and the start fails.
func startCartridge(cmd *exec.Cmd) error {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= createSuspended
	if err := cmd.Start(); err != nil {
		return err
	}
	err := putInJobs(cmd.Process.Pid)
	if err == nil {
		err = resume(cmd.Process.Pid)
	}
	if err != nil {
		endGroup(cmd.Process.Pid)
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return err
	}
	return nil
}

type threadEntry struct {
	Size           uint32
	Usage          uint32
	ThreadID       uint32
	OwnerProcessID uint32
	BasePriority   int32
	DeltaPriority  int32
	Flags          uint32
}

// resume has a process that was made suspended begin. It has one thread, which
// neither os/exec nor syscall gives out: it is found among the system's.
func resume(pid int) error {
	cannot := func(what string, err error) error {
		return fmt.Errorf("the cartridge (pid %d), made suspended, cannot begin: %s: %w", pid, what, err)
	}
	threads, err := syscall.CreateToolhelp32Snapshot(syscall.TH32CS_SNAPTHREAD, 0)
	if err != nil {
		return cannot("the threads cannot be listed", err)
	}
	defer syscall.CloseHandle(threads)
	entry := threadEntry{}
	entry.Size = uint32(unsafe.Sizeof(entry))
	found, _, err := procThread32First.Call(uintptr(threads), uintptr(unsafe.Pointer(&entry)))
	for ; found != 0; found, _, err = procThread32Next.Call(uintptr(threads), uintptr(unsafe.Pointer(&entry))) {
		if entry.OwnerProcessID != uint32(pid) {
			continue
		}
		thread, _, err := procOpenThread.Call(threadSuspendResume, 0, uintptr(entry.ThreadID))
		if thread == 0 {
			return cannot("its thread cannot be opened", err)
		}
		defer syscall.CloseHandle(syscall.Handle(thread))
		if before, _, err := procResumeThread.Call(thread); uint32(before) == ^uint32(0) {
			return cannot("its thread cannot be resumed", err)
		}
		return nil
	}
	return cannot("it has no thread", err)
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

// exitOf waits until a process this one started has exited, and leaves it to be
// collected.
func exitOf(pid int) error {
	process, err := syscall.OpenProcess(syscall.SYNCHRONIZE, false, uint32(pid))
	if err != nil {
		return err
	}
	defer syscall.CloseHandle(process)
	if _, err := syscall.WaitForSingleObject(process, syscall.INFINITE); err != nil {
		return err
	}
	return nil
}
