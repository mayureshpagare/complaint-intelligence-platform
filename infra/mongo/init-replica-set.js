const config = {
    _id: "rs0", // must match --replSet
    members: [
        { _id: 0, host: "mongo1:27017" },
        { _id: 1, host: "mongo2:27018" },
        { _id: 2, host: "mongo3:27019" },
    ],
};

try {
    rs.initiate(config);
    print("Replica set rs0 initiated");
} catch (error) {
    // Safe to re-run: only "already done" is ignored
    if (error.codeName !== "AlreadyInitialized") throw error;
    print("Replica set rs0 already initiated, nothing to do");
}

// Wait up to 60 seconds for the election
let states = [];
for (let attempt = 0; attempt < 60; attempt++) {
    states = rs.status().members.map((m) => m.stateStr);
    const primaries = states.filter((s) => s === "PRIMARY").length;
    const secondaries = states.filter((s) => s === "SECONDARY").length;
    if (primaries === 1 && secondaries === 2) break;
    sleep(1000);
}
print(`Members: ${states.join(", ")}`);
if (states.filter((s) => s === "PRIMARY").length !== 1) {
    throw new Error("No primary was elected within 60 seconds");
  }