import heapq
from itertools import count
import time

from pm4py.objects.petri_net.semantics import execute, is_enabled


class PrefixAlignmentRecalculator:
    MAX_EXPLORED_STATES = 100_000

    def calculate_cost(self, activities, model):
        return self.calculate_alignment(activities, model)["cost"]

    def calculate_alignment(self, activities, model):
        net = model["net"]
        initial_marking = model["initial_marking"]
        ordered_places = sorted(net.places, key=lambda place: place.name)
        activity_sequence = tuple(activities)

        def state_key(activity_index, marking):
            return activity_index, tuple(
                marking.get(place, 0) for place in ordered_places
            )

        queue = []
        insertion_order = count()
        initial_state = (0, initial_marking)
        initial_key = state_key(*initial_state)
        lowest_cost_by_state = {initial_key: 0}
        heapq.heappush(queue, (0, next(insertion_order), initial_state, [], []))

        explored_states = 0
        start = time.time()
        while queue:
            cost, _, (activity_index, marking), log_path, model_path = heapq.heappop(queue)
            current_key = state_key(activity_index, marking)
            if cost != lowest_cost_by_state.get(current_key):
                continue

            explored_states += 1
            if explored_states > self.MAX_EXPLORED_STATES:
                raise RuntimeError(
                    "Prefix alignment search exceeded "
                    f"{self.MAX_EXPLORED_STATES} states; the Petri net may be unbounded"
                )

            if activity_index == len(activity_sequence):
                end = time.time()
                return {
                    "cost": float(cost),
                    "log_path": log_path,
                    "model_path": model_path,
                    "processing_time": end-start
                }

            self._add_search_state(
                queue,
                lowest_cost_by_state,
                insertion_order,
                activity_index + 1,
                marking,
                cost + 1,
                ordered_places,
                log_path + [activity_sequence[activity_index]],
                model_path + [None],
            )

            for transition in sorted(net.transitions, key=lambda item: item.name):
                if not is_enabled(transition, net, marking):
                    continue

                next_marking = execute(transition, net, marking)
                transition_label = transition.label
                model_move_cost = 0 if transition_label is None else 1
                model_path_step = (
                    transition_label if transition_label is not None else transition.name
                )

                self._add_search_state(
                    queue,
                    lowest_cost_by_state,
                    insertion_order,
                    activity_index,
                    next_marking,
                    cost + model_move_cost,
                    ordered_places,
                    log_path + [None],
                    model_path + [model_path_step],
                )

                if transition_label == activity_sequence[activity_index]:
                    self._add_search_state(
                        queue,
                        lowest_cost_by_state,
                        insertion_order,
                        activity_index + 1,
                        next_marking,
                        cost,
                        ordered_places,
                        log_path + [activity_sequence[activity_index]],
                        model_path + [model_path_step],
                    )

        raise RuntimeError("No prefix alignment could be found for the observed events")

    def _add_search_state(
        self,
        queue,
        lowest_cost_by_state,
        insertion_order,
        activity_index,
        marking,
        cost,
        ordered_places,
        log_path,
        model_path,
    ):
        marking_key = tuple(marking.get(place, 0) for place in ordered_places)
        state_key = activity_index, marking_key
        if cost >= lowest_cost_by_state.get(state_key, float("inf")):
            return

        lowest_cost_by_state[state_key] = cost
        heapq.heappush(
            queue,
            (
                cost,
                next(insertion_order),
                (activity_index, marking),
                log_path,
                model_path,
            ),
        )
