-- Wireshark helper: shows the RJDAP header fields instead of raw bytes.
--
-- Use it without installing:   wireshark -X lua_script:rjdap.lua baseline/run1.pcap
-- Or install it: Wireshark > Help > About Wireshark > Folders > "Personal Lua
-- Plugins", copy this file there and restart Wireshark.
--
-- Useful display filters:
--   rjdap.type == 5                 only ACK_RESULT
--   rjdap.task == 25                the whole life of task 25
--   rjdap.attempt > 1               tasks that were dispatched again
--   rjdap.frag_count > 1            fragmented tasks

local rjdap = Proto("rjdap", "RJDAP")
local names = {[1] = "WORKER_JOIN", [2] = "HEARTBEAT", [3] = "TASK_DISPATCH",
               [4] = "TASK_RESULT", [5] = "ACK_RESULT"}
local f = rjdap.fields
f.id         = ProtoField.uint16("rjdap.id", "Protocol_ID", base.HEX)
f.version    = ProtoField.uint8("rjdap.version", "Version")
f.type       = ProtoField.uint8("rjdap.type", "Message_Type", base.DEC, names)
f.task       = ProtoField.uint32("rjdap.task", "Task_ID")
f.worker     = ProtoField.uint16("rjdap.worker", "Worker_ID")
f.epoch      = ProtoField.uint16("rjdap.epoch", "Worker_Epoch")
f.attempt    = ProtoField.uint8("rjdap.attempt", "Attempt_Num")
f.frag_index = ProtoField.uint8("rjdap.frag_index", "Fragment_Index")
f.frag_count = ProtoField.uint8("rjdap.frag_count", "Fragment_Count")
f.length     = ProtoField.uint16("rjdap.length", "Payload_Length")
f.checksum   = ProtoField.uint32("rjdap.checksum", "Payload_Checksum", base.HEX)
f.payload    = ProtoField.string("rjdap.payload", "Payload")

function rjdap.dissector(buf, pinfo, tree)
  if buf:len() < 21 or buf(0, 2):uint() ~= 0x524A then return 0 end
  pinfo.cols.protocol = "RJDAP"
  local t = tree:add(rjdap, buf(), "RJDAP")
  t:add(f.id, buf(0, 2))
  t:add(f.version, buf(2, 1))
  t:add(f.type, buf(3, 1))
  t:add(f.task, buf(4, 4))
  t:add(f.worker, buf(8, 2))
  t:add(f.epoch, buf(10, 2))
  t:add(f.attempt, buf(12, 1))
  t:add(f.frag_index, buf(13, 1))
  t:add(f.frag_count, buf(14, 1))
  t:add(f.length, buf(15, 2))
  t:add(f.checksum, buf(17, 4))
  if buf:len() > 21 then t:add(f.payload, buf(21)) end

  local kind, task = buf(3, 1):uint(), buf(4, 4):uint()
  local info = names[kind] or "unknown"
  if kind == 3 and task == 0 then
    info = "STOP (queue finished)"
  elseif kind >= 3 then
    info = info .. " task=" .. task .. " attempt=" .. buf(12, 1):uint()
  end
  info = info .. " worker=" .. buf(8, 2):uint()
  if buf(14, 1):uint() > 1 then
    info = info .. " fragment " .. (buf(13, 1):uint() + 1) .. "/" .. buf(14, 1):uint()
  end
  pinfo.cols.info = info
end

DissectorTable.get("udp.port"):add(9999, rjdap)
