package orchestrator

func canTransitionRun(from, to RunPhase) bool {
	if from == to {
		return true
	}
	allowed := map[RunPhase]map[RunPhase]bool{
		PhasePending:         {PhaseRunning: true, PhaseCancelled: true, PhaseFailed: true},
		PhaseRunning:         {PhaseWaitingApproval: true, PhaseSucceeded: true, PhaseFailed: true, PhaseCancelled: true},
		PhaseWaitingApproval: {PhaseRunning: true, PhaseFailed: true, PhaseCancelled: true},
		PhaseSucceeded:       {},
		PhaseFailed:          {PhasePending: true},
		PhaseCancelled:       {PhasePending: true},
	}
	return allowed[from][to]
}

func canTransitionTask(from, to TaskStatus) bool {
	if from == to {
		return true
	}
	allowed := map[TaskStatus]map[TaskStatus]bool{
		TaskCreated:         {TaskReady: true, TaskFailed: true},
		TaskReady:           {TaskRunning: true, TaskFailed: true},
		TaskRunning:         {TaskWaitingApproval: true, TaskSucceeded: true, TaskFailed: true},
		TaskWaitingApproval: {TaskReady: true, TaskFailed: true},
		TaskSucceeded:       {},
		TaskFailed:          {TaskReady: true},
	}
	return allowed[from][to]
}

func setRunPhase(run *AgentRun, to RunPhase) bool {
	if !canTransitionRun(run.Phase, to) {
		return false
	}
	run.Phase = to
	run.Version++
	return true
}

func setTaskStatus(task *Task, to TaskStatus) bool {
	if !canTransitionTask(task.Status, to) {
		return false
	}
	task.Status = to
	task.Version++
	return true
}
