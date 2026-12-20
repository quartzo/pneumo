package actor

// MonitorDownType is the internal message type delivered to a monitoring
// actor when a monitored incarnation dies.
const MonitorDownType = "pneumo.system.monitor_down"

// MonitorRef identifies one one-way monitor established with Monitor.
type MonitorRef uint64

// MonitorDown is the payload delivered to the observer's mailbox. It mirrors
// Erlang's {'DOWN', Ref, process, Pid, Reason} message: the monitor does not
// follow restarts, it fires once for the monitored incarnation.
type MonitorDown struct {
	Ref    MonitorRef
	Target ActorRef
	Reason string
}

type monitorEntry struct {
	observer ActorID
	target   ActorID
}

// Monitor makes observer receive one MonitorDown message if target dies.
// Both actors are local incarnations in this v0; the observer is normally a
// supervisor actor. The monitor is removed automatically when either side is
// removed.
func (r *Runtime) Monitor(observer, target ActorID) (MonitorRef, bool) {
	r.localMu.RLock()
	_, observerOK := r.local[observer]
	_, targetOK := r.local[target]
	r.localMu.RUnlock()
	if !observerOK || !targetOK {
		return 0, false
	}
	ref := MonitorRef(r.nextMonitor.Add(1))

	r.monMu.Lock()
	r.monitors[ref] = monitorEntry{observer: observer, target: target}
	if r.byTarget[target] == nil {
		r.byTarget[target] = make(map[MonitorRef]struct{})
	}
	r.byTarget[target][ref] = struct{}{}
	if r.byObserver[observer] == nil {
		r.byObserver[observer] = make(map[MonitorRef]struct{})
	}
	r.byObserver[observer][ref] = struct{}{}
	r.monMu.Unlock()
	return ref, true
}

// Demonitor cancels a monitor. It is safe to call for an already fired or
// unknown reference.
func (r *Runtime) Demonitor(ref MonitorRef) bool {
	r.monMu.Lock()
	defer r.monMu.Unlock()
	m, ok := r.monitors[ref]
	if !ok {
		return false
	}
	delete(r.monitors, ref)
	delete(r.byTarget[m.target], ref)
	delete(r.byObserver[m.observer], ref)
	return true
}

type monitorNotification struct {
	observer ActorID
	down     *MonitorDown
}

// detachMonitors removes monitors owned by a dying observer and collects the
// ones watching a dying target. Called from RemoveLocal after the target has
// left the local directory, so the observer sees an already-dead target.
func (r *Runtime) detachMonitors(dying ActorID, targetRef ActorRef, reason string) []monitorNotification {
	r.monMu.Lock()
	defer r.monMu.Unlock()

	// A dead observer cannot receive DOWN messages anymore.
	for ref := range r.byObserver[dying] {
		m, ok := r.monitors[ref]
		if !ok {
			continue
		}
		delete(r.monitors, ref)
		delete(r.byTarget[m.target], ref)
	}
	delete(r.byObserver, dying)

	var notifications []monitorNotification
	for ref := range r.byTarget[dying] {
		m, ok := r.monitors[ref]
		if !ok {
			continue
		}
		delete(r.monitors, ref)
		delete(r.byObserver[m.observer], ref)
		if m.observer == dying {
			continue
		}
		notifications = append(notifications, monitorNotification{
			observer: m.observer,
			down: &MonitorDown{
				Ref:    ref,
				Target: targetRef,
				Reason: reason,
			},
		})
	}
	delete(r.byTarget, dying)
	return notifications
}

func (r *Runtime) deliverMonitorDown(observer ActorID, down *MonitorDown) {
	entry, ok := r.LookupLocal(observer)
	if !ok {
		return
	}
	entry.deliver(&Message{
		TargetActorID: observer,
		TargetEpoch:   r.epoch,
		Type:          MonitorDownType,
		Payload:       down,
		SenderID:      down.Target.ActorID,
	})
}
