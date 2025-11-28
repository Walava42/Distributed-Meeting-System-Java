package didameetings.server;

import java.util.Map.Entry;

public class RequestExecuter implements Runnable {
    DidaMeetingsServerState server_state;


    public RequestExecuter(DidaMeetingsServerState state) {
        this.server_state = state;
    }

    @Override
    public void run() {
        while (true) {
            PaxosInstance nextInstance =  server_state.paxos_log.testAndSetEntry(server_state.completed_entries);
            while (true) {
				synchronized (server_state.req_history) {
					RequestRecord record = server_state.req_history.getIfDecided(nextInstance.command_id);
					if (record != null) {
						synchronized (record) {
							DidaMeetingsCommand  command = record.getRequest();
							boolean result = false;
							
							
							DidaMeetingsAction  action = command.getAction();

							// //System.out.println("Action  = " + action);
							switch (action) {
							case DidaMeetingsAction.OPEN:
								//System.out.println("It is an open request with id = " + command.getMeetingId() + " and max = " + this.server_state.max_participants);
								result = this.server_state.meeting_manager.open(command.getMeetingId(), this.server_state.max_participants);
								break;
							case DidaMeetingsAction.ADD:
								result = this.server_state.meeting_manager.addAndClose(command.getMeetingId(), command.getParticipantId());
								break;
							case DidaMeetingsAction.TOPIC:
								result = this.server_state.meeting_manager.setTopic(command.getMeetingId(), command.getParticipantId(), command.getTopicId());
								break;
							case DidaMeetingsAction.CLOSE:
								result = this.server_state.meeting_manager.close(command.getMeetingId());
								break;
							case DidaMeetingsAction.DUMP:
								this.server_state.meeting_manager.dump();
								result = true;
								break;
							default:
								result = false;
								System.err.println("*** Unknown command ****");
								break;
							}
							
							record.setResponse(result);
							this.server_state.req_history.moveToProcessed(record.getId());
							System.out.println("--------------------\nEXECUTED\nRequest with id " + record.getId() + "\n\n" + nextInstance.toString() +
								"\n--------------------\n");

							server_state.completed_entries++;
							break;
						}
					}  
				}

				synchronized (this) {
					try {
						this.wait();
					} catch (InterruptedException e) {}
				}

            }
		
        }
    }
}
