--!strict
--!optimize 2
--!native
--[[
Copyright 2026 Yarik_superpro

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
	You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
	See the License for the specific language governing permissions and
		limitations under the License.
]]
--Settings
local __WorkersReady = 0 --Initialized worker count (Internal don't touch)
local WorkersRequired = 1 --Workers needed to start (Ammount of script inits to start)
local retry_establish_session_limit = 4 --Extra opening attempts
local retry_establish_session_delay = 1 --Opening retry delay (seconds)
local retry_close_session_delay = 7 --Closing retry delay (seconds)
local retry_close_session_limit = 3 --Extra closing attempts 
local AutoSave_initial = 70 --First autosave delay (seconds)
local AutoSave_delay = 60 --Autosave interval (seconds)
local retry_AutoSave_delay = 5 --Autosave retry delay (seconds)
local retry_AutoSave_limit = 1 --Extra autosave attempts
local session_ask_to_close_timeout = 60 --Maximum handoff wait (seconds)
local session_ask_to_close_expired_timeout = 15 --Expired-owner grace (seconds)
local session_ask_to_close_attempts = 10 --Publish attempts per message
local session_ask_to_close_retry_delay = 0.03 --Publish retry delay (seconds)
local session_limit_seconds = 300 --Ownership expiry (seconds)
local last_stand_before_expiry = 20 --Last Stand lead time (seconds)
local last_stand_attempts = 1 --Last Stand total attempts
local last_stand_retry_delay = 1 --Last Stand retry delay (seconds)
local last_stand_retention_seconds = 43200 --Failed Last Stand retention (seconds)
local StartingSize = 1024 --Initial write buffer size (bytes)
local max_opcodes = 255 --Callback array capacity

local string_Session_Closed = "Session_Closed_"
local string_Session_ToldToClose = "Session_ToldToClose_"
local string_PlayerData = "PlayerData"

--#include <kick.luau>
local Kick:index<Player,"Kick">

Kick = function(plr:Player,message:string?)
	local _Kick = plr.Kick
	Kick=_Kick
	_Kick(plr,message)
end::typeof(Kick)
--\include

local GetService = game.GetService::index<typeof(game),"GetService">
local JobId = game.JobId
local JobIdSize = #JobId
local DataStoreService = GetService(game,"DataStoreService")::DataStoreService
local Players = GetService(game,"Players")::Players
local MessagingService = GetService(game,"MessagingService")::MessagingService
local PlayerData = DataStoreService:GetDataStore(string_PlayerData)
local UpdateAsync = PlayerData.UpdateAsync
local PublishAsync = MessagingService.PublishAsync
local SubscribeAsync = MessagingService.SubscribeAsync
local GetServerTimeNow = workspace.GetServerTimeNow

--#include <getmetadata.luau>
local GetMetadata:index<DataStoreKeyInfo,"GetMetadata">

GetMetadata = function(info:DataStoreKeyInfo)
	local _GetMetadata = info.GetMetadata
	GetMetadata=_GetMetadata
	return _GetMetadata(info)
end::typeof(GetMetadata)
--\include

export type WriteFunction = (plr:Player,buff:buffer,start:number)->(buffer,number)
export type ReadFunction = (plr:Player,buff:buffer,start:number)->number
export type PlrArgFunction = (plr:Player)->()
export type Info_Message<T> = {Data:T,Sent:number}

local WriteCallback = table.create(max_opcodes)::{[number]:WriteFunction}
local ReadCallback = table.create(max_opcodes)::{[number]:ReadFunction}
local DefaultCallback = table.create(max_opcodes)::{[number]:PlrArgFunction}
local CleanseCallback = table.create(max_opcodes)::{[number]:PlrArgFunction}
local UnexpectedCarry = {}::{[Player]:{[number]:buffer}}
local Sessions = {}::{[number]:Player}
local Session_LastWrite = {}::{[number]:number}
local Session_Target = {}::{[number]:Player}
local Session_WritingSave = {}::{[number]:true}
local Session_Closed_signal = {}::{[number]:thread}
local Session_CloseRequests = {}::{[number]:string}
local AutoUpdate_thread = {}::{[number]:thread}
local PlayerDataLoaded = {}::{(Player)->()}
local Empty = buffer.create(0)

local GetPlayerDataBuffer = function(Plr:Player):buffer
	local buff = buffer.create(StartingSize)
	local pos = 0
	for _,v in WriteCallback do
		local n,p = v(Plr,buff,pos)
		buff=n
		pos+=p
	end
	local carry = UnexpectedCarry[Plr]
	local bounds = pos
	for _,v in carry do bounds+=buffer.len(v) end
	if bounds==0 then return Empty end
	local new = buffer.create(bounds)
	buffer.copy(new,0,buff,0,pos)
	for _,v in carry do
		buffer.copy(new,pos,v)
		pos+=buffer.len(v)
	end
	return new
end

local CleanseRuntimeData = function(Plr:Player,UserId:number):()
	UnexpectedCarry[Plr]=nil
	Sessions[UserId]=nil
	Session_LastWrite[UserId]=nil
	for _,v in CleanseCallback do v(Plr) end
end

local LoadData = function(plr:Player,data:buffer):()
	local carry = {}::{[number]:buffer}
	UnexpectedCarry[plr]=carry
	local missing = table.clone(DefaultCallback)
	local pos = 0
	local len = buffer.len(data)
	while pos<len do
		local opcode = buffer.readu8(data,pos)
		local read = ReadCallback[opcode]
		if read then
			pos+=read(plr,data,pos)
			missing[opcode]=nil
		else
			local size = bit32.rshift(buffer.readu32(data,pos),8)+4
			local chunk = buffer.create(size)
			buffer.copy(chunk,0,data,pos,size)
			carry[opcode]=chunk
			pos+=size
		end
	end
	for _,v in missing do v(plr) end
end

local AskToClose = function(id:number,timer:thread,topic:string,request:buffer):()
	for attempt=1,session_ask_to_close_attempts do
		if AutoUpdate_thread[id]~=timer then break end
		if pcall(PublishAsync,MessagingService,topic,request) then break end
		task.wait(session_ask_to_close_retry_delay)
	end
end

local ReplyClosed = function(job:string,UserId:number):()
	local topic = string_Session_Closed..job
	for attempt=1,session_ask_to_close_attempts do
		if pcall(PublishAsync,MessagingService,topic,UserId) then break end
		task.wait(session_ask_to_close_retry_delay)
	end
end

local PlayerAdded_func:(plr:Player)->()

local LastStand_AfterExpired = function(plr:Player,UserId:number,key:string,list:{number}):()
	AutoUpdate_thread[UserId]=nil
	if Session_WritingSave[UserId] or (Sessions[UserId]~=plr) then return end
	Session_WritingSave[UserId]=true
	local func = function(_,metadata:DataStoreKeyInfo?):any
		if (not metadata) or (GetMetadata(metadata).JobId~=JobId) then return end
		return GetPlayerDataBuffer(plr),list
	end
	local try
	for attempt=1,last_stand_attempts do
		try=pcall(UpdateAsync,PlayerData,key,func)
		if try or Session_Target[UserId] then break end
		if attempt<last_stand_attempts then task.wait(last_stand_retry_delay) end
	end
	local Target = Session_Target[UserId]
	if try or (not Target) then CleanseRuntimeData(plr,UserId) end
	local job = Session_CloseRequests[UserId]
	Session_CloseRequests[UserId]=nil
	if try and job then task.spawn(ReplyClosed,job,UserId) end
	Session_WritingSave[UserId]=nil
	if Target then task.spawn(PlayerAdded_func,Target) end
end

local LastStand_NotExpired = function(plr:Player,UserId:number,key:string,list:{number}):()
	AutoUpdate_thread[UserId]=nil
	if Session_WritingSave[UserId] or (Sessions[UserId]~=plr) then return end
	Session_WritingSave[UserId]=true
	local func = function(_,metadata:DataStoreKeyInfo?):any
		if (not metadata) or (GetMetadata(metadata).JobId~=JobId) then return end
		return GetPlayerDataBuffer(plr),list
	end
	local try
	for attempt=1,last_stand_attempts do
		try=pcall(UpdateAsync,PlayerData,key,func)
		if try or Session_Target[UserId] then break end
		if attempt<last_stand_attempts then task.wait(last_stand_retry_delay) end
	end
	if try then
		CleanseRuntimeData(plr,UserId)
		local job = Session_CloseRequests[UserId]
		Session_CloseRequests[UserId]=nil
		if job then task.spawn(ReplyClosed,job,UserId) end
	end
	Session_WritingSave[UserId]=nil
	local Target = Session_Target[UserId]
	if Target then
		task.spawn(PlayerAdded_func,Target)
	elseif not try then
		AutoUpdate_thread[UserId]=task.delay(last_stand_retention_seconds,LastStand_AfterExpired,plr,UserId,key,list)
	end
end

local AttemptCloseSession = function(plr:Player,UserId:number,key:string,list:{number}):()
	if Session_WritingSave[UserId] or (Sessions[UserId]~=plr) then return end
	Session_WritingSave[UserId]=true
	AutoUpdate_thread[UserId]=nil
	local func = function(_,metadata:DataStoreKeyInfo?):any
		if (not metadata) or (GetMetadata(metadata).JobId~=JobId) then return end
		return GetPlayerDataBuffer(plr),list
	end
	local try = pcall(UpdateAsync,PlayerData,key,func)
	if (not try) and (not Session_Target[UserId]) then
		for i=1,retry_close_session_limit do
			task.wait(retry_close_session_delay)
			try=pcall(UpdateAsync,PlayerData,key,func)
			if try or Session_Target[UserId] then break end
		end
	end
	if try then
		CleanseRuntimeData(plr,UserId)
		local job = Session_CloseRequests[UserId]
		Session_CloseRequests[UserId]=nil
		if job then
			task.spawn(ReplyClosed,job,UserId)
		end
	end
	Session_WritingSave[UserId]=nil
	local Target = Session_Target[UserId]
	if Target then
		task.spawn(PlayerAdded_func,Target)
	elseif not try then
		local remaining = Session_LastWrite[UserId]+session_limit_seconds-GetServerTimeNow(workspace)
		if remaining>=last_stand_before_expiry then
			AutoUpdate_thread[UserId]=task.delay(remaining-last_stand_before_expiry,LastStand_NotExpired,plr,UserId,key,list)
		else
			AutoUpdate_thread[UserId]=task.delay(last_stand_retention_seconds,LastStand_AfterExpired,plr,UserId,key,list)
		end
	end
end

local AutoUpdate:(plr:Player,UserId:number,key:string,list:{number})->()
AutoUpdate = function(plr:Player,UserId:number,key:string,list:{number}):()
	AutoUpdate_thread[UserId]=nil
	if Session_WritingSave[UserId] then return end
	Session_WritingSave[UserId]=true
	local writtenAt:number
	local func = function(value:buffer?,metadata:DataStoreKeyInfo?):any
		if (not metadata) or (GetMetadata(metadata).JobId~=JobId) then return end
		writtenAt=GetServerTimeNow(workspace)
		return GetPlayerDataBuffer(plr),list,{JobId=JobId,Set=writtenAt}
	end
	local try,value = pcall(UpdateAsync,PlayerData,key,func)
	if not try then
		for i=1,retry_AutoSave_limit do
			task.wait(retry_AutoSave_delay)
			try,value=pcall(UpdateAsync,PlayerData,key,func)
			if try then break end
		end
	end
	if try and (not value) then
		local Target = Session_Target[UserId]
		Session_Target[UserId]=nil
		if Target then Kick(Target,"The session belongs to another server.") end
		CleanseRuntimeData(plr,UserId)
		local job = Session_CloseRequests[UserId]
		Session_CloseRequests[UserId]=nil
		if job then
			task.spawn(ReplyClosed,job,UserId)
		end
		Session_WritingSave[UserId]=nil
		return
	end
	local Target = Session_Target[UserId]
	if try and Target and (Target~=plr) then
		value=GetPlayerDataBuffer(plr)
		CleanseRuntimeData(plr,UserId)
		LoadData(Target,value)
		Sessions[UserId]=Target
		Session_LastWrite[UserId]=writtenAt
		AutoUpdate_thread[UserId]=task.delay(AutoSave_delay,AutoUpdate,Target,UserId,key,list)
		Session_WritingSave[UserId]=nil
		for _,callback in PlayerDataLoaded do callback(Target) end
		return
	end
	if try then Session_LastWrite[UserId]=writtenAt end
	Session_WritingSave[UserId]=nil
	if Session_Target[UserId] then
		AutoUpdate_thread[UserId]=task.delay(AutoSave_delay,AutoUpdate,(if try then Target else plr),UserId,key,list)
	else
		AttemptCloseSession(Sessions[UserId],UserId,key,list)
	end
end::typeof(AutoUpdate)

PlayerAdded_func = function(plr:Player):()
	local UserId = plr.UserId
	Session_Target[UserId]=plr
	if Session_WritingSave[UserId] or (Sessions[UserId]==plr) then return end
	local pending = AutoUpdate_thread[UserId]
	if pending then task.cancel(pending); AutoUpdate_thread[UserId]=nil end
	Session_WritingSave[UserId]=true
	local key = tostring(UserId)
	local list = {UserId}
	local previous = Sessions[UserId]
	local writtenAt:number
	local try,data
	local blockedJob:string?
	local blockedUntil:number
	local func = function(value:buffer?,metadata:DataStoreKeyInfo?):any
		if not Session_Target[UserId] then blockedJob=nil;return end
		local now = GetServerTimeNow(workspace)
		if metadata then
			local info = GetMetadata(metadata)
			local job = info.JobId
			if job==JobId then
				if previous then value=GetPlayerDataBuffer(previous) end
			elseif job then
				local expires = (info.Set::number)+session_limit_seconds
				if expires>now then
					blockedJob=job
					blockedUntil=expires
					return
				end
				if blockedJob~=job then
					blockedJob=job
					blockedUntil=0
					return
				end
				if (blockedUntil==0) or (now<blockedUntil) then return end
			end
		end
		if not value then value=Empty end
		writtenAt=now
		return value,list,{JobId=JobId,Set=now}
	end
	for i=0,retry_establish_session_limit do
		if not Session_Target[UserId] then break end
		try,data=pcall(UpdateAsync,PlayerData,key,func)
		if try and data then break end
		if i==retry_establish_session_limit then break end
		if not try then
			task.wait(retry_establish_session_delay)
		elseif blockedJob then
			local message = buffer.create(9+JobIdSize)
			buffer.writef64(message,0,UserId)
			buffer.writeu8(message,8,JobIdSize)
			buffer.writestring(message,9,JobId)
			local now = GetServerTimeNow(workspace)
			local delay:number
			if blockedUntil<=now then
				delay=session_ask_to_close_expired_timeout
				blockedUntil=now+delay
			else
				delay=math.min(blockedUntil-now,session_ask_to_close_timeout)
			end
			local waiting = coroutine.running()
			Session_Closed_signal[UserId]=waiting
			AutoUpdate_thread[UserId]=task.delay(delay,task.defer,waiting)
			task.defer(AskToClose,UserId,AutoUpdate_thread[UserId],string_Session_ToldToClose..blockedJob,message)
			coroutine.yield()
			Session_Closed_signal[UserId]=nil
			AutoUpdate_thread[UserId]=nil
		end
	end
	local Target = Session_Target[UserId]
	if try and data and Target then
		if previous then CleanseRuntimeData(previous,UserId) end
		LoadData(Target,data)
		Sessions[UserId]=Target
		Session_LastWrite[UserId]=writtenAt
		AutoUpdate_thread[UserId]=task.delay(AutoSave_initial,AutoUpdate,Target,UserId,key,list)
		Session_WritingSave[UserId]=nil
		for _,callback in PlayerDataLoaded do callback(Target) end
		return
	end
	if Target then Kick(Target,"Unable to open your data session.") end
	Session_Target[UserId]=nil
	if previous then
		Session_WritingSave[UserId]=nil
		AttemptCloseSession(previous,UserId,key,list)
		return
	end
	func = function(value:buffer?,metadata:DataStoreKeyInfo?):any
		if (not metadata) or (GetMetadata(metadata).JobId~=JobId) then return end
		return value,list
	end
	for i=0,retry_close_session_limit do
		try=pcall(UpdateAsync,PlayerData,key,func)
		if try or Session_Target[UserId] then break end
		if i<retry_close_session_limit then task.wait(retry_close_session_delay) end
	end
	if try then
		local job = Session_CloseRequests[UserId]
		Session_CloseRequests[UserId]=nil
		if job then
			task.spawn(ReplyClosed,job,UserId)
		end
	end
	Session_WritingSave[UserId]=nil
	Target=Session_Target[UserId]
	if Target then task.spawn(PlayerAdded_func,Target) end--im really paranoid about callstack growing hence why i used task.spawn here
end::typeof(PlayerAdded_func)

local PlayerRemoving_func = function(plr:Player):()
	local UserId = plr.UserId
	if Session_Target[UserId]~=plr then return end
	Session_Target[UserId]=nil
	if Session_WritingSave[UserId] then
		if Session_Closed_signal[UserId] then
			task.cancel(AutoUpdate_thread[UserId])
			task.spawn(Session_Closed_signal[UserId])
		end
		return
	end
	local pending = AutoUpdate_thread[UserId]
	if pending then task.cancel(pending); AutoUpdate_thread[UserId]=nil end
	AttemptCloseSession(Sessions[UserId],UserId,tostring(UserId),{UserId})
end

local Subscribe_ToldToClose = function(info:Info_Message<buffer>):()
	local data = info.Data
	local UserId = buffer.readf64(data,0)
	Session_CloseRequests[UserId]=buffer.readstring(data,9,buffer.readu8(data,8))
	local Target = Session_Target[UserId]
	Session_Target[UserId]=nil
	if Target then Kick(Target,"Your data session was requested by another server.") end
	if Session_WritingSave[UserId] then
		if Session_Closed_signal[UserId] then
			task.cancel(AutoUpdate_thread[UserId])
			task.spawn(Session_Closed_signal[UserId])
		end
		return
	end
	local pending = AutoUpdate_thread[UserId]
	if pending then task.cancel(pending); AutoUpdate_thread[UserId]=nil end
	local plr = Sessions[UserId]
	if plr then
		AttemptCloseSession(plr,UserId,tostring(UserId),{UserId})
	else
		Session_WritingSave[UserId]=true
		local key = tostring(UserId)
		local list = {UserId}
		local func = function(value:buffer?,metadata:DataStoreKeyInfo?):any
			if (not metadata) or (GetMetadata(metadata).JobId~=JobId) then return end
			return value,list
		end
		local try
		for i=0,retry_close_session_limit do
			try=pcall(UpdateAsync,PlayerData,key,func)
			if try or Session_Target[UserId] then break end
			if i<retry_close_session_limit then task.wait(retry_close_session_delay) end
		end
		local job = Session_CloseRequests[UserId]
		Session_CloseRequests[UserId]=nil
		if try then
			task.spawn(ReplyClosed,job,UserId)
		end
		Session_WritingSave[UserId]=nil
		Target=Session_Target[UserId]
		if Target then PlayerAdded_func(Target) end
	end
end

local Subscribe_Session_Closed = function(info:Info_Message<number>):()
	local UserId = info.Data
	if Session_Closed_signal[UserId] then
		task.cancel(AutoUpdate_thread[UserId])
		task.spawn(Session_Closed_signal[UserId])
	end
end

local RegisterPlayerDataLoaded = function(callback:PlrArgFunction):()
	table.insert(PlayerDataLoaded,callback)
end

local UnregisterPlayerDataLoaded = function(callback:PlrArgFunction):()
	local position = table.find(PlayerDataLoaded,callback)
	if position then table.remove(PlayerDataLoaded,position) end
end

local RegisterOpcode = function(opcode:number,write:WriteFunction,read:ReadFunction,def:PlrArgFunction,clear:PlrArgFunction):()
	WriteCallback[opcode]=write
	ReadCallback[opcode]=read
	DefaultCallback[opcode]=def
	CleanseCallback[opcode]=clear
end

local RegisterDynamicOpcode = function(opcode:number,write:WriteFunction,read:ReadFunction,def:PlrArgFunction,clear:PlrArgFunction):()
	WriteCallback[opcode]=write
	ReadCallback[opcode]=read
	DefaultCallback[opcode]=def
	CleanseCallback[opcode]=clear
	for plr,carry in UnexpectedCarry do
		local data = carry[opcode]
		if data then
			read(plr,data,0)
			carry[opcode]=nil
		else
			def(plr)
		end
	end
end

local UnloadDynamicOpcode = function(opcode:number):()
	local write = WriteCallback[opcode]
	local clear = CleanseCallback[opcode]
	local buff = buffer.create(StartingSize)
	for plr,carry in UnexpectedCarry do
		local data,size = write(plr,buff,0)
		if size>0 then
			local chunk = buffer.create(size)
			buffer.copy(chunk,0,data,0,size)
			carry[opcode]=chunk
		else
			carry[opcode]=nil
		end
		buff=data
		clear(plr)
	end
	WriteCallback[opcode]=nil
	ReadCallback[opcode]=nil
	DefaultCallback[opcode]=nil
	CleanseCallback[opcode]=nil
end

local WorkerInit = function():()
	__WorkersReady+=1
	if __WorkersReady~=WorkersRequired then return end
	local toldConnection = SubscribeAsync(MessagingService,string_Session_ToldToClose..JobId,Subscribe_ToldToClose)
	local closedConnection = SubscribeAsync(MessagingService,string_Session_Closed..JobId,Subscribe_Session_Closed)
	local joinConnection = Players.PlayerAdded:Connect(PlayerAdded_func)
	local leaveConnection = Players.PlayerRemoving:Connect(PlayerRemoving_func)
	game:BindToClose(function():()
		joinConnection:Disconnect()
		leaveConnection:Disconnect()
		toldConnection:Disconnect()
		closedConnection:Disconnect()
		table.clear(Session_Target)
		for UserId,pending in AutoUpdate_thread do
			task.cancel(pending)
			if Session_WritingSave[UserId] then
				task.spawn(Session_Closed_signal[UserId])
			else
				AutoUpdate_thread[UserId]=nil
			end
		end
		for UserId,plr in Sessions do task.defer(AttemptCloseSession,plr,UserId,tostring(UserId),{UserId}) end
		task.wait()
		while true do
			if not (next(Sessions) or next(Session_WritingSave)) then break end
			task.wait()
		end
	end)
	for _,plr in Players:GetPlayers() do task.defer(PlayerAdded_func,plr) end
end

export type WorkerInit = typeof(WorkerInit)
export type RegisterOpcode = typeof(RegisterOpcode)
export type RegisterDynamicOpcode = typeof(RegisterDynamicOpcode)
export type UnloadDynamicOpcode = typeof(UnloadDynamicOpcode)
export type Sessions = typeof(Sessions)
export type RegisterPlayerDataLoaded = typeof(RegisterPlayerDataLoaded)
export type UnregisterPlayerDataLoaded = typeof(UnregisterPlayerDataLoaded)

return {
	[1] = WorkerInit;
	[2] = RegisterOpcode;
	[3] = RegisterDynamicOpcode;
	[4] = UnloadDynamicOpcode;
	[5] = Sessions;
	[6] = RegisterPlayerDataLoaded;
	[7] = UnregisterPlayerDataLoaded;
}
