-- Copyright 2017-2019 Railnova SA <support@railnova.eu>, Nikita Marchant <nikita.marchant@gmail.com>
-- Copyright 2026 Marcin Kasznia
-- SPDX-License-Identifier: BSD-2-Clause
--
-- Redistribution and use in source and binary forms, with or without modification, are permitted
-- provided that the following conditions are met:
--
-- 1. Redistributions of source code must retain the above copyright notice, this list of
-- conditions and the following disclaimer.
--
-- 2. Redistributions in binary form must reproduce the above copyright notice, this list of
-- conditions and the following disclaimer in the documentation and/or other materials provided
-- with the distribution.
--
-- THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
-- IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
-- FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR
-- CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
-- CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
-- SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
-- THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR
-- OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
-- POSSIBILITY OF SUCH DAMAGE.

api_version = 4

-- 36 km/h makes 0.1 s equal to 1 m.
local base_speed = 36
-- The limit of OSRM for a turn duration is 3276.7 s.
local switch_turn_penalty = 600
local crossing_penalty = 3000

local service_factors = {
  spur = 10,
  siding = 2,
  yard = 2,
  crossover = 2,
}

function setup()
  return {
    properties = {
      max_speed_for_map_matching = 220 / 3.6,
      weight_name = 'duration',
      continue_straight_at_waypoint = false,
    },
    default_mode = mode.train,
    default_speed = base_speed,
  }
end

local function parse_maxspeed(value)
  if not value or not value:match("^%s*%+?%d+%s*$") then
    return nil
  end
  local speed = tonumber(value)
  if not speed or speed <= 0 then
    return nil
  end
  return speed
end

local function maxspeed_factor(limit)
  if not limit then
    return 1.0
  end
  return 1.0 + 0.5 * (1.0 - math.min(limit, 160) / 160.0)
end

function process_node(profile, node, result, relations)
  result.barrier = false
  -- Traffic lights mark flat crossings for process_turn, which cannot read node tags.
  result.traffic_lights = node:get_value_by_key("railway") == "railway_crossing"
end

function process_way(profile, way, result, relations)
  local railway = way:get_value_by_key("railway")
  if railway ~= "rail" and railway ~= "construction" then
    return
  end
  -- Keep this construction filter identical to tracks.py.
  if railway == "construction" then
    local construction = way:get_value_by_key("construction")
    if construction and construction ~= "rail" and construction ~= "railway" then
      return
    end
  end

  local service = way:get_value_by_key("service")
  local service_factor = service and service_factors[service] or nil
  local cost = 1.0

  if service_factor then
    cost = cost * service_factor
  elseif railway == "construction" then
    cost = cost * 2.0
  end

  local forward_cost = cost
  local backward_cost = cost
  if not service then
    local default_limit = parse_maxspeed(way:get_value_by_key("maxspeed"))
    local forward_limit =
      parse_maxspeed(way:get_value_by_key("maxspeed:forward")) or default_limit
    local backward_limit =
      parse_maxspeed(way:get_value_by_key("maxspeed:backward")) or default_limit
    forward_cost = forward_cost * maxspeed_factor(forward_limit)
    backward_cost = backward_cost * maxspeed_factor(backward_limit)
  end

  local preferred = way:get_value_by_key("railway:preferred_direction")
  if preferred == "forward" then
    backward_cost = backward_cost * 1.5
  elseif preferred == "backward" then
    forward_cost = forward_cost * 1.5
  end

  result.forward_mode = mode.train
  result.backward_mode = mode.train
  result.forward_speed = base_speed / forward_cost
  result.backward_speed = base_speed / backward_cost
end

function process_turn(profile, turn)
  -- Check a tagged node with 2 roads first, because OSRM can report a false
  -- angle there for a straight train.
  if turn.has_traffic_light and turn.number_of_roads == 2 then
    turn.duration = 0
  -- Check the flat crossing rule before the reversal rule, because a wrong
  -- exit above 90 degrees at a flat crossing must cost 3000 s, not 600 s.
  -- The 4.5-degree limit applies only to tagged nodes.
  elseif turn.has_traffic_light and turn.number_of_roads > 3 and math.abs(turn.angle) > 4.5 then
    turn.duration = crossing_penalty
  elseif turn.is_u_turn or math.abs(turn.angle) > 90 then
    turn.duration = switch_turn_penalty
  else
    turn.duration = 0
  end
end

return {
  setup = setup,
  process_way = process_way,
  process_node = process_node,
  process_turn = process_turn,
}
