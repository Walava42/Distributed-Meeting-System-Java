package didameetings.server;

import didameetings.DidaMeetingsMaster;
import didameetings.DidaMeetingsMasterServiceGrpc;

import io.grpc.stub.StreamObserver;

public class DidaMeetingsMasterServiceImpl extends DidaMeetingsMasterServiceGrpc.DidaMeetingsMasterServiceImplBase {
    DidaMeetingsServerState server_state;

    public DidaMeetingsMasterServiceImpl(DidaMeetingsServerState state) {
	    this.server_state = state;
    }

    @Override
    public void newballot(DidaMeetingsMaster.NewBallotRequest request, StreamObserver<DidaMeetingsMaster.NewBallotReply> responseObserver) {
	////System.out.println(request);

	int request_id       = request.getReqid();
	int new_ballot       = request.getNewballot();
	int completed_ballot = request.getCompletedballot();;

	// for debug purposes
	////System.out.println("Current ballot = " + this.server_state.getCurrentBallot() + " new ballot = " + new_ballot + " completed ballot = " + completed_ballot);

	this.server_state.setCompletedBallot (completed_ballot);
	
	if (new_ballot > this.server_state.getCurrentBallot()) {
	    this.server_state.setCurrentBallot (new_ballot);

	    this.server_state.main_loop.wakeupToWork();

	    completed_ballot = this.server_state.waitForCompletedBallot(new_ballot);
	}
	else {
	    completed_ballot = this.server_state.getCompletedBallot();
	}
	
	DidaMeetingsMaster.NewBallotReply.Builder response_builder = DidaMeetingsMaster.NewBallotReply.newBuilder();
	response_builder.setReqid(request_id);
	response_builder.setCompletedballot(completed_ballot);

	DidaMeetingsMaster.NewBallotReply response = response_builder.build();
	responseObserver.onNext(response);
       	responseObserver.onCompleted();
    }

    @Override
    public void setdebug(DidaMeetingsMaster.SetDebugRequest request, StreamObserver<DidaMeetingsMaster.SetDebugReply> responseObserver) {
        // for debug purposes
        ////System.out.println(request);

        boolean response_value = true;

        int request_id = request.getReqid();
        int mode = request.getMode();

        // Set server-state debug mode
        this.server_state.setDebugMode(mode);

        // for debug purposes
        ////System.out.println("Setting debug mode to = " + this.server_state.getDebugMode());

        // handle debug mode
        switch(mode) {
            case DidaMeetingsServerState.MODE_CRASH:
                // for debug purposes
                //System.out.println("DEBUG: Crashing on purpose.");
                System.exit(1);
                break;

            case DidaMeetingsServerState.MODE_FREEZE:
                //System.out.println("Debug: Freezing all requests.");
                this.server_state.setDebugMode(DidaMeetingsServerState.MODE_FREEZE);
                break;

            case DidaMeetingsServerState.MODE_UNFREEZE:
                //System.out.println("DEBUG: Unfreezing.");
                this.server_state.setDebugMode(DidaMeetingsServerState.MODE_UNFREEZE);
                break;

            case DidaMeetingsServerState.MODE_SLOW_ON:
                //System.out.println("DEBUG: Activating slow mode.");
                this.server_state.setDebugMode(DidaMeetingsServerState.MODE_SLOW_ON);
                break;

            case DidaMeetingsServerState.MODE_SLOW_OFF:
                //System.out.println("DEBUG: Deactivating slow mode.");
                this.server_state.setDebugMode(DidaMeetingsServerState.MODE_SLOW_OFF);
                break;
            case DidaMeetingsServerState.SET_LEADER:
                //System.out.println("DEBUG: Setting as leader.");
                this.server_state.am_leader = true;
                break;
            case DidaMeetingsServerState.UNSET_LEADER:
                //System.out.println("DEBUG: Unsetting as leader.");
                this.server_state.am_leader = false;
                break;
            default:
                ////System.out.println("Unknown debug mode");
                response_value = false;
                break;
        }

        DidaMeetingsMaster.SetDebugReply.Builder response_builder = DidaMeetingsMaster.SetDebugReply.newBuilder();
        response_builder.setReqid(request_id);
        response_builder.setAck(response_value);

        DidaMeetingsMaster.SetDebugReply response = response_builder.build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void setconfig(DidaMeetingsMaster.SetConfigRequest request, StreamObserver<DidaMeetingsMaster.SetConfigReply> responseObserver) {
        boolean response_value = true;

        int request_id = request.getReqid();

        this.server_state.moveConfig();
        
        
        DidaMeetingsMaster.SetConfigReply.Builder response_builder = DidaMeetingsMaster.SetConfigReply.newBuilder();
        response_builder.setReqid(request_id);
        response_builder.setAck(response_value);

        DidaMeetingsMaster.SetConfigReply response = response_builder.build();


        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
