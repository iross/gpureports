// Time conversions between the API and the viewer's browser.
//
// The API's times are UTC without a zone suffix ("2026-12-18T20:00"): the collectors
// record naive UTC timestamps, and the server reads naive query times as UTC. The
// dashboard shows every time in the viewer's local timezone.

function bucketDate(bucket) {
    return new Date(bucket + 'Z');
}

function pad2(n) {
    return n.toString().padStart(2, '0');
}

// "YYYY-MM-DD HH:MM" in local time.
function formatLocal(date) {
    return `${date.getFullYear()}-${pad2(date.getMonth() + 1)}-${pad2(date.getDate())} ` +
           `${pad2(date.getHours())}:${pad2(date.getMinutes())}`;
}

function formatBucket(bucket) {
    return formatLocal(bucketDate(bucket));
}

// A datetime-local input's value (local wall time) as the API's naive UTC form.
function localInputToUtc(value) {
    return new Date(value).toISOString().slice(0, 16);
}

// Heatmap header ticks: one at the first bucket of each local hour, labelled with its
// local time, with the date added at the first bucket of each local day.
function hourTicks(buckets) {
    const ticks = [];
    let prev = null;
    buckets.forEach((bucket, index) => {
        const d = bucketDate(bucket);
        const startsHour = prev ? d.getHours() !== prev.getHours() : d.getMinutes() === 0;
        const startsDay = prev ? d.getDate() !== prev.getDate() : d.getHours() === 0 && d.getMinutes() === 0;
        if (startsHour) {
            const label = startsDay
                ? `${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}`
                : `${pad2(d.getHours())}:${pad2(d.getMinutes())}`;
            ticks.push({ index, label });
        }
        prev = d;
    });
    return ticks;
}

function localTimezoneName() {
    return Intl.DateTimeFormat().resolvedOptions().timeZone;
}

if (typeof module !== 'undefined') {
    module.exports = { bucketDate, formatLocal, formatBucket, localInputToUtc, hourTicks, localTimezoneName };
}
