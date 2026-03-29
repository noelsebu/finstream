// SSE live event feed
const eventList = document.getElementById('event-list');

if (eventList) {
    const evtSource = new EventSource('/events/stream');
    evtSource.onmessage = (e) => {
        const event = JSON.parse(e.data);
        const li = document.createElement('li');
        li.classList.toggle('anomaly', event.eventType === 'ANOMALY');
        li.textContent = `${event.timestamp} | ${event.symbol} | ${event.price} | ${event.eventType}`;
        eventList.prepend(li);
        // cap at 50
        while (eventList.children.length > 50) {
            eventList.removeChild(eventList.lastChild);
        }
    };
    evtSource.onerror = () => {
        console.warn('SSE connection lost, will retry…');
    };
}
