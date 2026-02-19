const { EventStore } = require("../../src/storage/eventStore");

describe("EventStore", () => {
	test("adds and returns events", () => {
		const store = new EventStore();
		const event = { eventId: "evt-1", userId: "u1" };

		expect(store.addEvent(event)).toBe(true);
		expect(store.getAll()).toEqual([event]);
	});

	test("rejects duplicates", () => {
		const store = new EventStore();
		const event = { eventId: "evt-2", userId: "u2" };

		expect(store.addEvent(event)).toBe(true);
		expect(store.addEvent(event)).toBe(false);
		expect(store.getAll()).toHaveLength(1);
	});
});
