package didameetings.server;

import java.util.*;

import didameetings.core.*;
import didameetings.configs.*;
import didameetings.configs.ConfigurationScheduler;

import didameetings.DidaMeetingsMain;
import didameetings.DidaMeetingsPaxos;
import didameetings.DidaMeetingsPaxosServiceGrpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;


public class DidaMeetingsServerState {
    int                         max_participants;
    MeetingManager              meeting_manager;
    ConfigurationScheduler      scheduler;
    int                         base_port;
    int                         my_id;
    RequestHistory              req_history;
    PaxosLog                    paxos_log;

    List<Integer>               all_participants;
    int                         n_participants;
    String[]                    targets;
    ManagedChannel[]            channels;
    DidaMeetingsPaxosServiceGrpc.DidaMeetingsPaxosServiceStub[] async_stubs;

    boolean                     am_leader;

    int                         n_servers;

    private int                 current_ballot;
    private int                 completed_ballot;
    private int                 debug_mode;
 
    MainLoop                    main_loop;
    Thread                      main_loop_worker;

    int                         completed_entries;

    RequestExecuter             executer; 
    Thread                      executer_worker; 

    int                         config;

    static final int MODE_CRASH = 1;
    static final int MODE_FREEZE = 2;
    static final int MODE_UNFREEZE = 3;
    static final int MODE_SLOW_ON = 4;
    static final int MODE_SLOW_OFF = 5;
    static final int SET_LEADER = 6;
    static final int UNSET_LEADER = 7;
    private final Random random = new Random();


    public synchronized void moveConfig() {
      this.config++;

      if (this.config % n_servers == this.my_id) {
        this.am_leader = true;
      }
      else {
        this.am_leader = false;
      }
    }

    public DidaMeetingsServerState(int port, int myself, char schedule, int max) {
		this.max_participants = max;
		this.meeting_manager  = new MeetingManager();
		this.scheduler        = new ConfigurationScheduler (schedule);
		this.base_port        = port;
		this.my_id            = myself;
    this.am_leader        = this.my_id == 0 ? true : false;
		this.debug_mode       = 0;
		this.current_ballot   = 0;
		this.completed_ballot = -1;
    this.completed_entries = 0;
    this.config           = 0;
		this.req_history      = new RequestHistory();
		this.paxos_log        = new PaxosLog();
    this.n_servers        = 3;
		this.main_loop        = new MainLoop(this);
    this.executer         = new RequestExecuter(this);

		// init comms
		this.all_participants = this.scheduler.allparticipants ();
		this.n_participants = all_participants.size();
		
		this.targets = new String[this.n_participants];
		for (int i = 0; i < this.n_participants; i++) {
			int target_port = this.base_port + all_participants.get(i);
			this.targets[i] = new String();
			this.targets[i] = "localhost:" + target_port;
			System.out.printf("targets[%d] = %s%n", i, targets[i]);
		}
		
		this.channels = new ManagedChannel[this.n_participants];
		for (int i = 0; i < this.n_participants; i++) 
			this.channels[i] = ManagedChannelBuilder.forTarget(this.targets[i]).usePlaintext().build();
		
		this.async_stubs = new DidaMeetingsPaxosServiceGrpc.DidaMeetingsPaxosServiceStub[this.n_participants];
		for (int i = 0; i < this.n_participants; i++) 
			this.async_stubs[i] = DidaMeetingsPaxosServiceGrpc.newStub(this.channels[i]);	

		// start worker
		this.main_loop_worker = new Thread (main_loop);
		this.main_loop_worker.start();

    this.executer_worker = new Thread(executer);
    this.executer_worker.start();

    }

    public synchronized int getCurrentBallot () {
		return this.current_ballot;
    }
    
    public synchronized void setCurrentBallot (int ballot) {
		if (ballot > this.current_ballot)
	    	this.current_ballot = ballot;
    }

    public synchronized int getCompletedBallot () {
		return this.completed_ballot;
    }

    public int findMaxDecidedBallot () {
		int ballot = -1;
		int length = this.paxos_log.length();

		for (int i=0; i< length; i++) {
			PaxosInstance entry = this.paxos_log.getEntry(i);
			if (entry == null)
			return ballot;
			if (!entry.decided)
			return ballot;
			else if (entry.accept_ballot > ballot)
			ballot = entry.accept_ballot;

		}
		return ballot;
    }
    
    public synchronized void updateCompletedBallot (int ballot) {
		// WARNING: THIS ONLY WORKS FOR CONFIGURATIONS WHERE THERE IS NO NEED FOR STATE-TRANSFER!!!!!
		// NEEDS TO BE UPDATE FOR THE PROJECT


		ballot = this.findMaxDecidedBallot ();
		if (ballot > this.completed_ballot)
			this.completed_ballot = ballot;
		this.notifyAll();
    }

    
    public synchronized void setCompletedBallot (int ballot) {
		if (ballot > this.completed_ballot)
			this.completed_ballot = ballot;
		this.notifyAll();
    }

    
    public synchronized int waitForCompletedBallot(int ballot) {
        while (this.completed_ballot < ballot) {
            try {
				wait();
	    	}
	    	catch (InterruptedException e) {
	    	}
		}
	return this.completed_ballot;
    }

    public synchronized int getDebugMode () {
	    return this.debug_mode;
    }

    public synchronized void setDebugMode (int mode) {
        boolean wasFrozen = (this.debug_mode == MODE_FREEZE);
        this.debug_mode = mode;

        // If we are unfreezing, we need to notify all threads
        if (mode == MODE_UNFREEZE && wasFrozen){
            //System.out.println("Unfreezing server");
            this.notifyAll();
        }
    }

    public synchronized void checkAndWaitIfFrozen() {
        while (this.debug_mode == MODE_FREEZE) {
            try {
                //System.out.println("Server is frozen. Thread " + Thread.currentThread().getName() + " is waiting.");
                this.wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public void applyDelayIfSlowMode() {
        if (this.debug_mode == MODE_SLOW_ON) {
            try {
                // Generate a random delay, e.g., between 500 and 2000 milliseconds
                int delay = 500 + random.nextInt(1500);
                //System.out.println("Slow mode is ON. Delaying thread " + Thread.currentThread().getName() + " for " + delay + "ms.");
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

}
