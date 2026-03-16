import java.util.ArrayList;
import java.util.List;

public class BankingRiskAggregationMapReduceOCI {
    public static void main(String[] args) throws Exception {
        List<String> forwarded = new ArrayList<>();

        boolean hasProfile = false;
        boolean hasFramework = false;
        boolean hasGenerate = false;

        for (String arg : args) {
            if (arg.startsWith("--profile=")) {
                hasProfile = true;
            } else if (arg.startsWith("--framework=")) {
                hasFramework = true;
            } else if (arg.startsWith("--generate=")) {
                hasGenerate = true;
            }
            forwarded.add(arg);
        }

        if (!hasProfile) {
            forwarded.add("--profile=oci");
        }
        if (!hasFramework) {
            forwarded.add("--framework=yarn");
        }
        if (!hasGenerate) {
            forwarded.add("--generate=true");
        }

        BankingRiskAggregationMapReduceHDFS.main(forwarded.toArray(new String[0]));
    }
}
