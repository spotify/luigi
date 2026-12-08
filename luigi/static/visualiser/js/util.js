function escapeHtml(unsafe) {
  return unsafe
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#039;");
}

/* How long a task ran, in stripped ISO format (hh:mm:ss.f). Empty if it never ran,
   e.g. because it was already complete when it was scheduled. */
function durationLabel(task) {
  if (!task.time_running) {
    return "";
  }
  var finishTime = new Date(task.last_updated * 1000);
  var startTime = new Date(task.time_running * 1000);
  var duration = new Date(finishTime - startTime);
  var oneDayInMilliseconds = 24 * 60 * 60 * 1000;
  return duration.getTime() < oneDayInMilliseconds ? duration.toISOString().substr(11, 12) : "> 24h";
}
