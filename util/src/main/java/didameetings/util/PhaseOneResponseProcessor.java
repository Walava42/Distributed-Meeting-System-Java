package didameetings.util;

import java.security.KeyStore.Entry;
import java.util.ArrayList;
import java.util.Hashtable;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import didameetings.DidaMeetingsPaxos;
import didameetings.DidaMeetingsPaxos.EntryPair;
import didameetings.DidaMeetingsPaxosServiceGrpc;

import didameetings.configs.ConfigurationScheduler;

public class PhaseOneResponseProcessor extends GenericResponseProcessor<DidaMeetingsPaxos.PhaseOneReply>  {
    private ConfigurationScheduler   scheduler;
    private boolean                 accepted;
    private ConcurrentHashMap<Integer, Integer>  values;
    private int                      valballot;
    private int                      maxballot;
    
   
    
    public PhaseOneResponseProcessor (ConfigurationScheduler s, int l, int h) {
        // //System.out.println("Phase 1 processor constructor with low_ballot =" + l + " high_ballot = " + h);
        this.accepted    = true;
        this.values       = new ConcurrentHashMap<Integer, Integer>();
        this.valballot   = -1;
        this.maxballot   = -1;
        this.scheduler   = s;
    }

    public boolean getAccepted(Integer entry) {
	return this.accepted;
    }
    
    public ConcurrentHashMap<Integer, Integer>  getValues() {
	return this.values;
    }
    
    public int getValballot() {
	return this.valballot;
    }
    
    public int getMaxballot() {
	    return this.maxballot;
    }
    
    public synchronized boolean onNext(ArrayList<DidaMeetingsPaxos.PhaseOneReply> all_responses, DidaMeetingsPaxos.PhaseOneReply last_response){
        
        for (int i=0, len = last_response.getServerStateCount(); i < len; i++) {
            EntryPair e = last_response.getServerState(i);
            if (e.getMaxballot() > this.maxballot) {
                this.maxballot = e.getMaxballot();
            }
            if (e.getAccepted() == true && e.getValue() > 0) {
                this.values.put(e.getInstance(), e.getValue());
            }
        }

        return true;
    }

    public synchronized void addValue(int instance, int req_id) {
        values.put(instance, req_id);
    } 

    public synchronized boolean checkQuorumAccepted(ArrayList<DidaMeetingsPaxos.PhaseOneReply> all_responses){
        return true;
    }    
}
