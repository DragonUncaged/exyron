
local function hash_field(data, field)
  for i = 1, #data, 2 do
    if data[i] == field then return data[i + 1] end
  end
end
