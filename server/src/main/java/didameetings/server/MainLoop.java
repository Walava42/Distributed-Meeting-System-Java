package didameetings.server;

import java.time.InstantSource;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import didameetings.DidaMeetingsPaxos;
import didameetings.DidaMeetingsPaxosServiceGrpc;

import didameetings.util.GenericResponseCollector;
import didameetings.util.CollectorStreamObserver;
import didameetings.util.PhaseOneResponseProcessor;
import didameetings.util.PhaseTwoResponseProcessor;

import io.grpc.ManagedChannel;


public class MainLoop implements Runnable  {
    DidaMeetingsServerState server_state;

    private DidaMeetingsPaxosServiceGrpc.DidaMeetingsPaxosServiceStub[] async_stubs;

    private boolean has_work;
    private int next_log_entry;

	public static final int ENTRIES_STEP = 10;


	public class PhaseTwoRunnable implements Runnable {
		private DidaMeetingsServerState server_state;
		private ConcurrentHashMap<Integer, Integer> phase_one_results;
		private int entry;

		PhaseTwoRunnable(DidaMeetingsServerState server_state, ConcurrentHashMap<Integer, Integer> phase_one_results, int entry) {
			this.server_state = server_state;
			this.phase_one_results = phase_one_results;
			this.entry = entry;
		}

		@Override
		public void run() { 
			int           ballot           = this.server_state.getCurrentBallot ();

			List<Integer> acceptors        = this.server_state.scheduler.acceptors (ballot);
			int           quorum           = this.server_state.scheduler.quorum (ballot);
			int           n_acceptors      = acceptors.size();

			boolean ballot_aborted = false;

			int value = phase_one_results.get(entry);

			DidaMeetingsPaxos.PhaseTwoRequest.Builder phase_two_request = DidaMeetingsPaxos.PhaseTwoRequest.newBuilder();
			phase_two_request.setInstance(entry);
			phase_two_request.setRequestballot(ballot);
			phase_two_request.setValue(value);

			PhaseTwoResponseProcessor phase_two_processor = new PhaseTwoResponseProcessor(quorum);	

			ArrayList<DidaMeetingsPaxos.PhaseTwoReply> phase_two_responses = new ArrayList<DidaMeetingsPaxos.PhaseTwoReply>();
			GenericResponseCollector<DidaMeetingsPaxos.PhaseTwoReply> phase_two_collector = new GenericResponseCollector<DidaMeetingsPaxos.PhaseTwoReply>(phase_two_responses, n_acceptors, phase_two_processor);
			for (int i = 0; i < n_acceptors  ; i++) {
				CollectorStreamObserver<DidaMeetingsPaxos.PhaseTwoReply> phase_two_observer = new CollectorStreamObserver<DidaMeetingsPaxos.PhaseTwoReply>(phase_two_collector);
				this.server_state.async_stubs[acceptors.get(i)].phasetwo(phase_two_request.build(), phase_two_observer);
			}
			
			phase_two_collector.waitAndCheckForQuorum(quorum);
				
			synchronized (this.server_state) {

				if (phase_two_processor.getAccepted() == false) {
					ballot_aborted = true;
					this.server_state.setCurrentBallot(phase_two_processor.getMaxballot());
				} else {
					ballot_aborted = false;
				}

				if (ballot_aborted == false) {
					this.server_state.req_history.moveToDecided(value);

					PaxosInstance instance = this.server_state.paxos_log.getEntry(entry);

					this.server_state.setCompletedBallot(ballot);
					instance.command_id    = value;
					instance.decided       = true;


					System.out.println("--------------------\nDECISION\nRequest with id " + value + "\n\n" + instance.toString() +
									"\n--------------------\n");


					synchronized (this.server_state.executer) {
						this.server_state.executer.notifyAll();
					}
				}
			}
		}

	}

	private synchronized void doMultiPaxosPhaseTwo(ConcurrentHashMap<Integer, Integer> phase_one_results, int max_entry_number) {
		Set<Integer> entries = phase_one_results.keySet();
		HashMap<Integer, Thread> threads = new HashMap<Integer, Thread>(); 

		for (Integer entry : entries) {
			if (this.server_state.paxos_log.getEntry(entry).decided == true) {
				phase_one_results.remove(entry);
				if (threads.get(entry) != null) {
					threads.get(entry).interrupt();
					threads.remove(entry);
				}
				continue;
			}
			if (threads.get(entry) == null) {
				Thread t = new Thread( new PhaseTwoRunnable(server_state, phase_one_results, entry));
				threads.put(entry, t);
				t.start();
			}
		}
		
		try {
			for (Integer i : threads.keySet()) {
				threads.get(i).join();
			}
		} catch (InterruptedException e) {}
	}

	private synchronized ConcurrentHashMap<Integer, Integer> doMultiPaxosPhaseOne(ArrayList<PaxosInstance> entries, int entry_number) {
		int ballot = this.server_state.getCurrentBallot() + ENTRIES_STEP;
		int completed_ballot = this.server_state.getCompletedBallot();

		List<Integer> acceptors = this.server_state.scheduler.acceptors(ballot);
		int quorum = this.server_state.scheduler.quorum(ballot);
		int n_acceptors = acceptors.size();

		if (!this.server_state.am_leader) {
			return null;
		}

		this.server_state.setCurrentBallot(ballot);

		DidaMeetingsPaxos.PhaseOneRequest phase_one_request = DidaMeetingsPaxos.PhaseOneRequest
				.newBuilder()
				.setInstance(entry_number)
				.setRequestballot(ballot)
				.build();

		int low_ballot = Math.max(completed_ballot, 0);
		int high_ballot = ballot;

		ConcurrentHashMap<Integer, Integer> values = new ConcurrentHashMap<>();

		RequestRecord record = null;

		synchronized (this.server_state.req_history) {
			while (this.server_state.req_history.pending.isEmpty()) {
				try {
					this.server_state.req_history.wait();
				} catch (InterruptedException ignored) {}
			}
			record = this.server_state.req_history.getFirstPending();
			if (record != null) {
				values.put(this.server_state.paxos_log.getFirstNonDecidedEntry(this.server_state.completed_entries), record.getId());
			}
		}

		PhaseOneResponseProcessor phase_one_processor = new PhaseOneResponseProcessor(this.server_state.scheduler, low_ballot, high_ballot);

		ArrayList<DidaMeetingsPaxos.PhaseOneReply> phase_one_responses = new ArrayList<>();
		GenericResponseCollector<DidaMeetingsPaxos.PhaseOneReply> phase_one_collector = new GenericResponseCollector<>(phase_one_responses, n_acceptors, phase_one_processor);

		for (int i = 0; i < n_acceptors; i++) {
			CollectorStreamObserver<DidaMeetingsPaxos.PhaseOneReply> phase_one_observer =
					new CollectorStreamObserver<>(phase_one_collector);
			this.server_state.async_stubs[acceptors.get(i)]
					.phaseone(phase_one_request, phase_one_observer);
		}

		phase_one_collector.waitAndCheckForQuorum(quorum);

		int maxballot = phase_one_processor.getMaxballot();
		if (maxballot > this.server_state.getCurrentBallot()) {
			synchronized (this.server_state) {
				this.server_state.setCurrentBallot(maxballot);
				this.server_state.am_leader = false;
			}
			return null;
		}

		values.putAll(phase_one_processor.getValues());

		int n_entries = entries.size();
		int n_recv_values = phase_one_processor.getValues().size();

		for (int i = 0; i < n_entries - n_recv_values; i++) {
			record = this.server_state.req_history.getIfPending(i);
			if (record != null) {
				values.put(this.server_state.paxos_log.getFirstNonDecidedEntry(this.server_state.completed_entries),
						record.getId());
			} else {
				break;
			}
		}

		System.out.println(values.toString());


		return values;
	}

   


    public MainLoop(DidaMeetingsServerState state) {
		this.server_state   = state;
		this.has_work       = false;
		this.next_log_entry = -1;
    }

	@Override
    public void run() {
		boolean entry_processed = true;
		while (true) {
			while (server_state.am_leader == true) {
				if (entry_processed == true) {
					this.next_log_entry+=ENTRIES_STEP;
				}
				entry_processed = this.processEntry(this.next_log_entry);
			}
			while (server_state.am_leader == false) {
				synchronized (this) {
					try {
						this.wait();
					} catch (InterruptedException e) {}
				}
			}
		}
    }
      
    public synchronized void wakeupToWork() {
		this.has_work = true;
		notify();    
    }
   
 
    public synchronized boolean processEntry(int entry_number) {
		
		ArrayList<PaxosInstance> entries = this.server_state.paxos_log.testAndSetNonDecidedEntries(entry_number); 

		if (this.server_state.am_leader == true) { 
			ConcurrentHashMap<Integer, Integer> phase_one_results = doMultiPaxosPhaseOne(entries, entry_number);

			if (phase_one_results==null || phase_one_results.isEmpty()) {
				return false;
			}
		

			while (this.server_state.am_leader == true && phase_one_results.size() > 0) {
				doMultiPaxosPhaseTwo(phase_one_results, entry_number);
			}	
		}
		
		synchronized (server_state.req_history) {
			server_state.req_history.notifyAll();
		}

		return true;
	}
}