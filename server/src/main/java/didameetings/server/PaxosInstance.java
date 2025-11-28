package didameetings.server;


public class PaxosInstance {
    int instance_nb;
    int command_id;
    int read_ballot;
    int write_ballot;
    int read_ballot_value;
    int accept_ballot;
    int n_accepts;
    boolean decided;
    boolean value_is_locked;

    public PaxosInstance() {
	this.instance_nb     = 0;
        this.command_id      = 0;
        this.read_ballot     = -1;
        this.write_ballot    = -1;
	this.accept_ballot   = -1;
        this.n_accepts       = 0;
        this.read_ballot_value = 0;
	this.decided         = false;
        this.value_is_locked = false;
    }

    
    public PaxosInstance(int id) {
	this.instance_nb     = id;
        this.command_id      = 0;
        this.read_ballot     = -1;
        this.write_ballot    = -1;
	this.accept_ballot   = -1;
        this.n_accepts       = 0;
	this.decided         = false;
        this.value_is_locked = false;
    }

    public PaxosInstance(int id, int ballot) {
	this.instance_nb     = id;
        this.command_id      = 0;
        this.read_ballot     = ballot;
        this.write_ballot    = -1;
	this.accept_ballot   = -1;
        this.n_accepts       = 0;
	this.decided         = false;
        this.value_is_locked = false;
    }

    @Override 
    public String toString(){
        return "PAXOS INSTANCE"+
        "\nNth " + instance_nb + 
        "\nCommand id: " + command_id;
        //"\nRead Ballot: " + write_ballot+
        //"\nAccept ballot: " + accept_ballot+
        //"\nNumber of accepts: " + n_accepts+
        //"\nHas it decided: " + decided //+
        //"\nIs value locked" + value_is_locked;
    } 
}
