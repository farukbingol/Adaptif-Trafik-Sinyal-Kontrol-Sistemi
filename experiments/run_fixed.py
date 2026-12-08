import sys
import traci

scenario, seed = sys.argv[1], sys.argv[2]
TLS = [
    "GS_cluster_2043023758_2161447954",
    "cluster_1823532836_2161447957_2161447964_2161447965",
    "joinedS_6518087951_6518098789_cluster_3700597917_6518098788_9456718274",
]

traci.start(["sumo", "-c", "osm.sumocfg", "--no-step-log",
             "-r", f"scenarios/{scenario}.rou.xml", "--seed", seed,
             "--tripinfo-output", f"results/{scenario}_fixed_{seed}_tripinfo.xml"])
for t in TLS:
    traci.trafficlight.setProgram(t, "fixed")
while traci.simulation.getMinExpectedNumber() > 0:
    traci.simulationStep()
traci.close()
