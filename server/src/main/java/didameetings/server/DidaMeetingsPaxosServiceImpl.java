
package didameetings.server;


import java.util.*;

import didameetings.DidaMeetingsMain;
import didameetings.DidaMeetingsPaxos;
import didameetings.DidaMeetingsPaxosServiceGrpc;
import didameetings.DidaMeetingsPaxos.EntryPair;
import didameetings.util.GenericResponseCollector;
import didameetings.util.CollectorStreamObserver;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import io.grpc.Context;

public class DidaMeetingsPaxosServiceImpl extends DidaMeetingsPaxosServiceGrpc.DidaMeetingsPaxosServiceImplBase {
    DidaMeetingsServerState server_state;

    public DidaMeetingsPaxosServiceImpl(DidaMeetingsServerState state) {
	this.server_state = state;
    }
 
    @Override
	public void phaseone(DidaMeetingsPaxos.PhaseOneRequest request, 
						StreamObserver<DidaMeetingsPaxos.PhaseOneReply> responseObserver) {

		this.server_state.checkAndWaitIfFrozen();
        this.server_state.applyDelayIfSlowMode();
	
		int instance = request.getInstance();
		int ballot   = request.getRequestballot();

		DidaMeetingsPaxos.PhaseOneReply.Builder response_builder = 
			DidaMeetingsPaxos.PhaseOneReply.newBuilder()
										.setServerid(this.server_state.my_id);

		for (int i = instance - MainLoop.ENTRIES_STEP; i < instance; i++) {
			PaxosInstance entry = this.server_state.paxos_log.testAndSetEntry(i);

			boolean accepted = false;
			int value        = entry.command_id;
			int valballot    = entry.write_ballot;

			if (ballot >= this.server_state.getCurrentBallot()) {
				accepted = true;
				this.server_state.setCurrentBallot(ballot);
				entry.read_ballot = ballot;
			}

			int maxballot = this.server_state.getCurrentBallot();

			DidaMeetingsPaxos.EntryPair entry_pair = DidaMeetingsPaxos.EntryPair.newBuilder()
				.setInstance(i)
				.setRequestballot(ballot)
				.setAccepted(accepted)
				.setValballot(valballot)
				.setMaxballot(maxballot)
				.setValue(value)
				.build();

			response_builder.addServerState(entry_pair);
		}

		DidaMeetingsPaxos.PhaseOneReply response = response_builder.build();


		responseObserver.onNext(response);
		responseObserver.onCompleted();

	}


    @Override
    public void phasetwo(DidaMeetingsPaxos.PhaseTwoRequest request, StreamObserver<DidaMeetingsPaxos.PhaseTwoReply> responseObserver) {
        this.server_state.checkAndWaitIfFrozen();
        this.server_state.applyDelayIfSlowMode();


	int instance          = request.getInstance();
	int ballot            = request.getRequestballot();
	int value             = request.getValue();
	PaxosInstance entry   = this.server_state.paxos_log.testAndSetEntry(instance);
	boolean accepted      = false;
	int  maxballot        = ballot;

	if (ballot >= this.server_state.getCurrentBallot()) {
	    accepted           = true;
	    entry.command_id   = value;
	    entry.write_ballot = ballot;
	    this.server_state.setCurrentBallot(ballot);
		entry.read_ballot_value = value;
	}
	else
	    maxballot = this.server_state.getCurrentBallot();
	

	DidaMeetingsPaxos.PhaseTwoReply.Builder response_builder = DidaMeetingsPaxos.PhaseTwoReply.newBuilder();
	response_builder.setAccepted(accepted);
	response_builder.setInstance(instance);
	response_builder.setServerid(this.server_state.my_id);
	response_builder.setRequestballot(ballot);
	response_builder.setMaxballot(maxballot);


	DidaMeetingsPaxos.PhaseTwoReply response = response_builder.build();

	
	responseObserver.onNext(response);
	responseObserver.onCompleted();

	if (accepted == true) {
	    
	    Context ctx = Context.current().fork();
	    ctx.run(() -> {
		    List<Integer> learners = this.server_state.scheduler.learners(ballot);
		    int n_targets          = learners.size();
		    
		    DidaMeetingsPaxos.LearnRequest.Builder learn_request_builder = DidaMeetingsPaxos.LearnRequest.newBuilder();
		    learn_request_builder.setInstance(instance);
		    learn_request_builder.setValue(value);
		    learn_request_builder.setBallot(ballot);
		    
		    DidaMeetingsPaxos.LearnRequest learn_request = learn_request_builder.build();
		    
		
		    ArrayList<DidaMeetingsPaxos.LearnReply> learn_responses = new ArrayList<DidaMeetingsPaxos.LearnReply>();
		    GenericResponseCollector<DidaMeetingsPaxos.LearnReply> learn_collector = new GenericResponseCollector<DidaMeetingsPaxos.LearnReply>(learn_responses, n_targets);;
		    for (int i = 0; i < n_targets; i++) {
			CollectorStreamObserver<DidaMeetingsPaxos.LearnReply> learn_observer = new CollectorStreamObserver<DidaMeetingsPaxos.LearnReply>(learn_collector);
			this.server_state.async_stubs[learners.get(i)].learn(learn_request, learn_observer);
		    }
		});
	}
	
	
    }

    @Override
    public void learn(DidaMeetingsPaxos.LearnRequest request, StreamObserver<DidaMeetingsPaxos.LearnReply> responseObserver) {
        this.server_state.checkAndWaitIfFrozen();
        this.server_state.applyDelayIfSlowMode();


	int instance         = request.getInstance();
	int ballot           = request.getBallot();
	int value            = request.getValue();

	
	PaxosInstance entry  = this.server_state.paxos_log.testAndSetEntry(instance);
	

	this.server_state.setCurrentBallot(ballot);
	
	if (ballot == entry.accept_ballot) {
		entry.n_accepts++;
		if (entry.n_accepts >= this.server_state.scheduler.quorum(ballot)) {

			server_state.req_history.moveToDecided(value);

			this.server_state.updateCompletedBallot(ballot);
			entry.decided = true;
			entry.command_id    = value;


			synchronized (server_state.main_loop) {
				server_state.main_loop.notifyAll();
			}

			synchronized (server_state.executer) {
				server_state.executer.notifyAll();
			}
		}
	}
	else if (ballot > entry.accept_ballot) {
		entry.command_id     = value;
		entry.accept_ballot  = ballot;
		entry.n_accepts      = 1;
	}
	
	DidaMeetingsPaxos.LearnReply.Builder response_builder = DidaMeetingsPaxos.LearnReply.newBuilder();
	response_builder.setInstance(instance);
	response_builder.setBallot(ballot);

	DidaMeetingsPaxos.LearnReply response = response_builder.build();
	
		
	responseObserver.onNext(response);
	responseObserver.onCompleted();
    }

}
