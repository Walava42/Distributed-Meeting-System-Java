package didameetings.util;

import java.util.ArrayList;

import didameetings.DidaMeetingsPaxos;

public abstract class GenericResponseProcessor<T>  {

    abstract boolean onNext(ArrayList<T> all_responses, T last_response);
    abstract boolean checkQuorumAccepted(ArrayList<T> all_responses);
}
