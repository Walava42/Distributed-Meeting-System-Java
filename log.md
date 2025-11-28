<mark>8/9/2025 && 9/9/2025<mark>

Start of completing the baselines

Possible Problems: <br>
&emsp; Starting by analizing Mainloop.java while loop used in decision 

----
        while (next_entry.decided == false) {
            RequestRecord request_record   = this.server_state.req_history.getFirstPending();
            int           ballot           = this.server_state.getCurrentBallot ();
            int           completed_ballot = this.server_state.getCompletedBallot ();

            List<Integer> acceptors        = this.server_state.scheduler.acceptors (ballot);
            int           quorum           = this.server_state.scheduler.quorum (ballot);
            int           n_acceptors      = acceptors.size();
            
            if ((ballot > -1) && (request_record != null) && (this.server_state.scheduler.leader(ballot)==this.server_state.my_id)) {
            
            System.out.println("I am the leader for request with id " + request_record.getId());
            boolean ballot_aborted   = false;
            int phase_one_readballot = -1;
            int phase_two_value      = request_record.getId();
            
            // Paxos Phase One
            System.out.println("Going to run paxos phase 1");


            // send phase1
            DidaMeetingsPaxos.PhaseOneRequest.Builder phase_one_request_builder = DidaMeetingsPaxos.PhaseOneRequest.newBuilder();
            phase_one_request_builder.setInstance(entry_number);
            phase_one_request_builder.setRequestballot(ballot);

            DidaMeetingsPaxos.PhaseOneRequest phase_one_request = phase_one_request_builder.build();
            System.out.println("Going to send phase 1" + phase_one_request);
            
            int low_ballot = Math.max (completed_ballot, 0);
            int high_ballot = ballot;

----
&emsp;&emsp;&emsp;&emsp;|<br>
&emsp;&emsp;&emsp;&emsp;v
----            
            // PhaseOneResponseProcessor phase_one_processor = new PhaseOneResponseProcessor(this.server_state.scheduler, low_ballot, high_ballot);
            PhaseOneBogusProcessor phase_one_processor = new PhaseOneBogusProcessor(this.server_state.scheduler, low_ballot, high_ballot);
            
            ArrayList<DidaMeetingsPaxos.PhaseOneReply> phase_one_responses = new ArrayList<DidaMeetingsPaxos.PhaseOneReply>();
            GenericResponseCollector<DidaMeetingsPaxos.PhaseOneReply>  phase_one_collector = new GenericResponseCollector<DidaMeetingsPaxos.PhaseOneReply>(phase_one_responses, n_acceptors, phase_one_processor);
            
            for (int i = 0; i < n_acceptors; i++) {
                CollectorStreamObserver<DidaMeetingsPaxos.PhaseOneReply> phase_one_observer  = new CollectorStreamObserver<DidaMeetingsPaxos.PhaseOneReply>(phase_one_collector);
                this.server_state.async_stubs[acceptors.get(i)].phaseone(phase_one_request, phase_one_observer);
            }
            
            
            phase_one_collector.waitUntilDone();
            if (phase_one_processor.getAccepted() == false) {
                ballot_aborted = true;
                int maxballot = phase_one_processor.getMaxballot();
                if (maxballot > this.server_state.getCurrentBallot())
                this.server_state.setCurrentBallot(maxballot);
            }
            else if (phase_one_processor.getValballot() > -1)
                phase_two_value = phase_one_processor.getValue();

            
            System.out.println("Paxos phase 1 ended with aborted = " + ballot_aborted + " and read ballot = " + phase_one_processor.getValballot() + " and value " + phase_two_value);


            // Paxos Phase Two
            if (ballot_aborted == false) {			
                System.out.println("Going to run paxos phase 2");
            
                // send phase2
                DidaMeetingsPaxos.PhaseTwoRequest.Builder phase_two_request = DidaMeetingsPaxos.PhaseTwoRequest.newBuilder();
                phase_two_request.setInstance(entry_number);
                phase_two_request.setRequestballot(ballot);
                phase_two_request.setValue(phase_two_value);


                PhaseTwoResponseProcessor phase_two_processor = new PhaseTwoResponseProcessor(quorum);
                
                System.out.println("Calling peers with phase_two_request = " + phase_two_request);
                ArrayList<DidaMeetingsPaxos.PhaseTwoReply> phase_two_responses = new ArrayList<DidaMeetingsPaxos.PhaseTwoReply>();
                GenericResponseCollector<DidaMeetingsPaxos.PhaseTwoReply> phase_two_collector = new GenericResponseCollector<DidaMeetingsPaxos.PhaseTwoReply>(phase_two_responses, n_acceptors, phase_two_processor);
                for (int i = 0; i < n_acceptors  ; i++) {
                    CollectorStreamObserver<DidaMeetingsPaxos.PhaseTwoReply> phase_two_observer = new CollectorStreamObserver<DidaMeetingsPaxos.PhaseTwoReply>(phase_two_collector);
                    this.server_state.async_stubs[acceptors.get(i)].phasetwo(phase_two_request.build(), phase_two_observer);
                }
                
                System.out.println("Waiting for responses...");
                phase_two_collector.waitUntilDone();
                if (phase_two_processor.getAccepted() == false) {
                    ballot_aborted = true;
                    this.server_state.setCurrentBallot (phase_two_processor.getMaxballot());
                }
                System.out.println("Paxos phase 2 ended with ballot_aborted = " + ballot_aborted);
                }

            // After phase2
            if (ballot_aborted == false) {
                this.server_state.setCompletedBallot(ballot);
                next_entry.command_id    = phase_two_value;
                next_entry.decided       = true;
            }
            }

            
            if (next_entry.decided == false) {
            System.out.println("Entry not decided: waiting");
            this.has_work = false;
            while (this.has_work == false) {
                try {
                wait ();
                }
                catch (InterruptedException e) {
                }
            }
            }
            
        }
----

Saw by project spec that the problem is in phase 1 of paxos<br>

Found the modified processor bogus object<br><br>
<mark>// PhaseOneResponseProcessor phase_one_processor = new PhaseOneResponseProcessor(this.server_state.scheduler, low_ballot, high_ballot);
            PhaseOneBogusProcessor phase_one_processor = new PhaseOneBogusProcessor(this.server_state.scheduler, low_ballot, high_ballot);<mark>
        
Seeing how its checked

----
    phase_one_collector.waitUntilDone();
		if (phase_one_processor.getAccepted() == false) {
		    ballot_aborted = true;
		    int maxballot = phase_one_processor.getMaxballot();
		    if (maxballot > this.server_state.getCurrentBallot())
			this.server_state.setCurrentBallot(maxballot);
		}
		else if (phase_one_processor.getValballot() > -1)
		    phase_two_value = phase_one_processor.getValue();
----

Seems correct!<br>

POSSIBLE BUG:

----
    GenericResponseCollector<DidaMeetingsPaxos.PhaseOneReply>  phase_one_collector = new GenericResponseCollector<DidaMeetingsPaxos.PhaseOneReply>(phase_one_responses, n_acceptors, phase_one_processor);
----

It waits for all the acceptors, but its only needed a majority


<mark>10/9/2025<mark>

Takes to much time writing big log, will now rewrite vars in order to make code more readable
<br>
Staring by main loop
<br>
Took out vars on MainLoop:
-----
    private List<Integer> all_participants;
    private int n_participants;
    private String[] targets;
    private ManagedChannel[] channels;
    private DidaMeetingsPaxosServiceGrpc.DidaMeetingsPaxosServiceStub[] async_stubs;
-----

do not SEEM useful since grpc objects are done through *ServiceImpl.java classes DONE
<br>
Been correcting identation in ALL files
<br>
DidaMeetingsServer does not seem to have main loop? DONE
<br>
Renamed threads for wait and notify functions
<br>
To much stuff going on the modifications, see commit to see them
<br>
Rename Bogus Processor to just Porcessor
<br>
THinking in what should be eleminated in Phase one Processor


<mark>10/9/2025<mark>

Total Acceptors needed to accept a promise -> NOW only a quorum (for A is 2)


<mark>12/9/2025<mark>
POSSIBLE BUG
<br>
ADD RESPONSE MAKES MAIN LOOP ONLY WAIT FOR ONE RESPONSE - POSSIBLY THE BUG PROFESSOR WANTS?
<br>
In phase two teachers version sends phase two to all acceptors
<br>
PLEASE REVIEW UTILS CODE, CAN CREATE A MESS
<br>
CHOOSE OF THE VALUE IF ALSO WRONG!!

