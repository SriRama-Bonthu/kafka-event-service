class EventStore {
  constructor() {
    this.eventsById = new Map();
  }

  addEvent(event) {
    if (!event || !event.eventId) {
      return false;
    }

    if (this.eventsById.has(event.eventId)) {
      return false;
    }

    this.eventsById.set(event.eventId, event);
    return true;
  }

  getAll() {
    return Array.from(this.eventsById.values());
  }
}

module.exports = { EventStore };
