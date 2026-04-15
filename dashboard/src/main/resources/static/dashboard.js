// SSE live event feed
const eventList = document.getElementById('event-list');

if (eventList) {
    const evtSource = new EventSource('/events/stream');
    evtSource.onmessage = (e) => {
        const ev = JSON.parse(e.data);
        const li = document.createElement('li');
        li.classList.toggle('anomaly', ev.eventType === 'ANOMALY');
        const time = ev.timestamp ? ev.timestamp.slice(11, 19) : '';
        const px = typeof ev.price === 'number' ? ev.price.toFixed(4) : ev.price;
        li.innerHTML =
            `<span class="event-time">${time}</span>` +
            `<span class="event-sym">${ev.symbol}</span>` +
            `<span class="event-px">${px}</span>` +
            `<span style="color:var(--muted);font-size:0.65rem">${ev.eventType}</span>`;
        eventList.prepend(li);
        while (eventList.children.length > 60) {
            eventList.removeChild(eventList.lastChild);
        }
    };
    evtSource.onerror = () => console.warn('SSE reconnecting…');
}
