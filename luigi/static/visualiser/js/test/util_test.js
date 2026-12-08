module("util.js");

test("durationLabel", function() {
    equal(durationLabel({time_running: 1000, last_updated: 1061.5}), "00:01:01.500");
    equal(durationLabel({time_running: 1000, last_updated: 1000 + 24 * 60 * 60}), "> 24h");
});

test("durationLabel of a task that never ran", function() {
    // Already complete when it was scheduled
    equal(durationLabel({time_running: null, last_updated: 1796708021.5}), "");
    // Truncated from the graph
    equal(durationLabel({}), "");
});
