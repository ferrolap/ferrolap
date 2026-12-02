use arrow::array::{Int64Array, RecordBatch, StringArray, UInt64Array};

use super::{Arc, Engine, Error, ErrorKind, KillType, QueryOutput, Result, command_complete, rows};

impl Engine {
    pub(super) fn protocol_processlist(&self, full: bool) -> Result<QueryOutput> {
        let sessions = self.protocol_sessions.lock().unwrap();
        let mut connections: Vec<_> = sessions
            .values()
            .filter_map(|session| Some((session.connection.as_ref()?, session)))
            .collect();
        connections.sort_unstable_by_key(|(connection, _)| connection.id());

        let mut ids = Vec::new();
        let mut users = Vec::new();
        let mut hosts = Vec::new();
        let mut databases = Vec::new();
        let mut commands = Vec::new();
        let mut times = Vec::new();
        let mut states = Vec::new();
        let mut infos = Vec::new();
        for (connection, session) in connections {
            let Some((info, seconds)) = connection.activity(full) else {
                continue;
            };
            ids.push(u64::from(connection.id()));
            users.push(session.user.as_str());
            hosts.push(session.host.as_str());
            databases.push(session.database.lock().unwrap().clone());
            commands.push(if info.is_some() { "Query" } else { "Sleep" });
            times.push(seconds as i64);
            states.push("");
            infos.push(info);
        }
        rows(RecordBatch::try_from_iter_with_nullable([
            ("Id", Arc::new(UInt64Array::from(ids)) as _, false),
            ("User", Arc::new(StringArray::from(users)) as _, false),
            ("Host", Arc::new(StringArray::from(hosts)) as _, false),
            ("db", Arc::new(StringArray::from(databases)) as _, true),
            ("Command", Arc::new(StringArray::from(commands)) as _, false),
            ("Time", Arc::new(Int64Array::from(times)) as _, false),
            ("State", Arc::new(StringArray::from(states)) as _, false),
            ("Info", Arc::new(StringArray::from(infos)) as _, true),
        ]))
    }

    pub(super) fn kill_connection(
        &self,
        caller: u32,
        mode: KillType,
        id: &str,
    ) -> Result<QueryOutput> {
        if mode == KillType::Mutation {
            return Err(Error::unsupported("KILL MUTATION is not supported"));
        }
        let unknown = || Error::new(ErrorKind::UnknownThread, format!("Unknown thread id: {id}"));
        let target = id.parse::<u32>().map_err(|_| unknown())?;
        let sessions = self.protocol_sessions.lock().unwrap();
        let connection = sessions
            .values()
            .rev()
            .filter_map(|session| session.connection.as_ref())
            .find(|connection| connection.id() == target)
            .ok_or_else(unknown)?;
        if !connection.kill(mode == KillType::Connection, target == caller) {
            return Err(unknown());
        }
        Ok(command_complete())
    }
}
