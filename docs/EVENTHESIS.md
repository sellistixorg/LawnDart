# Eventhesis adapter

[Eventhesis](https://eventhesis.com) is a separate, complementary product.
It can output models (slice JSON) you can use as specs for building with
LawnDart. It does not generate LawnDart code.

The build kit is written against a generic slice spec (command, event,
entity, view, process, GWT, vertical slice). See
[Build kit](BUILD_KIT.md).

This page maps Eventhesis slice JSON onto that spec. Another canvas is another adapter page.

Academy is a reference host, not generated output.

## Eventhesis concept to LawnDart

| Eventhesis | Generic spec | Typical LawnDart implementation |
|---|---|---|
| Command | Command | `ICommand` plus an aggregate or DCB handler. |
| Event | Event | `IEvent` (putting `Id` and `Timestamp` first keeps events easy to scan; declaration order is not a runtime rule) plus `[EventTypeName("kebab-token")]`. Correlation, causation, and W3C trace live on the envelope (`EventMetadata` / `CommandMetadata`), not the payload. |
| Entity | Entity | `AggregateRoot<TState>` or `DcbEntity<TState>` declaring `Handle(TCommand)` |
| View | View | A read model. Lightweight: `ProjectionBase<TView>` plus scope attributes. Multi-stream views implement `IMultiStreamEntityResolver`. You may also fold against `IEventStore`. |
| Process / reaction | Process | `IReactor` / `IEventProcessor` / `ITaskProcessor` |
| GWT | GWT | `LawnDart.Testing` spec |
| Vertical slice | Vertical slice | `AddBoundedContext(name)` |

A View widget maps to a read model. The widget itself has no required .NET type.

Keep `ICommand` and `IEvent`. Hand-written events need a unique event name.
Put correlation, causation, and trace on the envelope, not the payload.

## Host grammar

See [DI Grammar](DI_GRAMMAR.md) for the frozen surface. A typical host:

```csharp
services.AddLawnDart(o => o.Tenancy = Tenancy.Single);
var ctx = services.AddBoundedContext("default");
ctx.UseInMemory(); // or UseSqlServer(...) or UsePostgres(...)
ctx.WithEventTypes<SomeEvent>();
ctx.WithCommandHandlers<SomeHandler>();
ctx.WithProjections(...);
services.AddLawnDartHttpCommands(typeof(SomeCommand).Assembly);
app.MapLawnDartCommands();
```

## Field mapping

The fixtures in [build-kit/eventhesis](https://github.com/sellistixorg/LawnDart/tree/main/build-kit/eventhesis) are two `get_slice` payloads: a state-change slice, Place Order, and a state-view slice, Order Ticket. This table uses only fields that appear in those payloads. The slice keys are defined in [SLICE_SPEC.md](https://github.com/sellistixorg/LawnDart/blob/main/build-kit/SLICE_SPEC.md). The slice spec does not depend on Eventhesis.

Ids such as `cmd_placeOrder` in the top-level arrays point at objects in `widgets` or, for entities that are not on this slice's card list, in `context.widgets`. Read the object with the same `id`.

A person or an agent still fills in: `specVersion`, the kebab-case `slice` id, `Guid Id` on every command, `Id` and `Timestamp` on every event, the kebab-case event `token`, `gwt[].name` test names, tenancy, and the store. Stop and list questions when a field type below has no slice type.

### Payload

| Eventhesis field | Slice key | Notes |
|---|---|---|
| `currentSeq` | none | Do not copy. It changes between versions. |
| `id` | none | Eventhesis id. The slice id is chosen by hand. |
| `name` | none | Display name, such as Place Order. PascalCase names below come from widget `name`, with spaces removed, and you confirm them. |
| `description` | `description` | Optional. The runtime does not read it. |
| `status` | none | Do not copy. It changes between versions. |
| `tags` | none | Slice tags are not these labels. |
| `noUi` | none | No slice key. |
| `sliceKind` | none | `state-change` carries commands and events. `state-view` carries a view. The slice file still has the same keys. |
| `translationDirection` | none | Present and null in both fixtures. No slice key. |
| `boundedContext` | `context` | Confirm the string `AddBoundedContext` will use. The reference hosts use a lowercase name. |
| `order` | none | Canvas order. |
| `actorRoleId` | none | Points at a role widget. No slice key. |
| `commands` | `commands` | Ids of command widgets. Empty on the state-view slice. |
| `events` | `events` | Ids of event widgets on this slice. Empty on the state-view slice. |
| `views` | `views` | Ids of view widgets. |
| `screens` | none | Ids of screen widgets. Screens are not a LawnDart type. |
| `entities` | `entity` | Ids of entity widgets. One slice has one `entity`. If several ids are listed, ask which one is the consistency boundary. |
| `processes` | `process` | Ids. Empty in both fixtures. |
| `roles` | none | Ids of role widgets. |
| `questions` | none | Open questions. Do not turn one into a command. |
| `errors` | `gwt` | An error id can become a `throws` case. See `thenErrorId`. |
| `externals` | none | No slice key. |
| `gwts` | `gwt` | Ids of gwt widgets. Empty means you have no scenario yet. Do not invent one. |
| `dependencies` | none | Empty in both fixtures. |
| `buildGuidance` | none | Instruction text. Do not copy the wording. |
| `buildChecklist` | none | A summary of the same ids. Do not copy the wording. |
| `widgets` | see below | The cards on this slice. Map each widget by `type`. |
| `gwtWidgets` | `gwt` | Same facts as the gwt widgets, plus canvas fields. |
| `context` | see below | Entities, rule sets, and enumerations the slice can see. |

### Widget fields shared by the cards

| Eventhesis field | Slice key | Notes |
|---|---|---|
| `widgets[].id` | none | Join key. Not a C# name. |
| `widgets[].type` | see below | `command`, `event`, `entity`, `view`, `gwt`, `screen`, `role`, `error`, `external`, or `question` in these payloads. |
| `widgets[].name` | name fields | Remove spaces to get a PascalCase candidate: Place Order becomes PlaceOrder. Confirm it. |
| `widgets[].description` | `description` | Optional. |
| `widgets[].x` | none | Canvas position. |
| `widgets[].y` | none | Canvas position. |
| `widgets[].width` | none | Canvas size. |
| `widgets[].height` | none | Canvas size. |
| `widgets[].complexityScore` | none | No slice key. |
| `widgets[].dateCreated` | none | No slice key. |
| `widgets[].lastUpdated` | none | No slice key. |

`context.widgets[]` uses the same entity fields as `widgets[]` for entities that are not cards on this slice. `gwtWidgets[]` repeats the gwt fields and adds `x`, `y`, `width`, `height`, `complexityScore`, `dateCreated`, and `lastUpdated`.

### Command widget

| Eventhesis field | Slice key | Notes |
|---|---|---|
| `widgets[].aggregateRootId` | `entity` | The entity this command handles. |
| `widgets[].events` | `events` | Event ids this command emits. Those events belong in `events` when this slice defines them. |
| `widgets[].state` | `commands[].fields` | Domain fields only. Do not add a field named Id. The record starts with `Guid Id`, which you add by hand. |
| `widgets[].isAsync` | none | No slice key. |
| `widgets[].handler` | none | Handler class name. The contract uses `{Command}Handler`. Confirm they match. |
| `widgets[].triggerSources` | none | No slice key. |
| `widgets[].requiredPermissions` | none | Authorization is not a slice field. See the HTTP skill if you add `[RequiresPermission]`. |
| `widgets[].ruleSetIds` | `entity.rules` | Look up `context.ruleSets`. |
| `widgets[].sliceId` | none | Eventhesis slice id. |

### Event widget

| Eventhesis field | Slice key | Notes |
|---|---|---|
| `widgets[].eventType` | `events[].name` | PascalCase record name, such as OrderPlaced. |
| `widgets[].source` | none | Display name of the command that caused the event. |
| `widgets[].state` | `events[].fields` | Domain fields, after `Id` and `Timestamp`, which you add by hand. |
| `widgets[].sliceId` | none | Eventhesis slice id. |

There is no token field. You choose the kebab-case `events[].token` for `[EventTypeName]`.

### Entity widget

| Eventhesis field | Slice key | Notes |
|---|---|---|
| `widgets[].entityType` | `entity.kind` | `AggregateRoot` is `aggregate`. These payloads have no DCB flag. An entity whose description says it is a dynamic consistency boundary is a candidate for `dcb`. Ask before you choose. `ValueObject` and `Entity` are not the slice entity unless you are told they are the boundary. |
| `widgets[].isAggregateRoot` | `entity.kind` | `true` supports `aggregate`. |
| `widgets[].isParent` | none | No slice key. |
| `widgets[].entities` | none | Child entity ids. They are not extra slice entities. |
| `widgets[].groupId` | none | Canvas group. |
| `widgets[].tags` | none | Labels such as aggregate or value-object. Not `Tag.Create` keys. |
| `widgets[].state` | `entity.stateFields` | Decision state. You name `entity.state`. |
| `context.widgets[].entityType` | `entity.kind` | Same as `widgets[].entityType` for an entity that is only in `context`. |
| `context.widgets[].isAggregateRoot` | `entity.kind` | Same as `widgets[].isAggregateRoot`. |
| `context.widgets[].isParent` | none | |
| `context.widgets[].parentEntityId` | none | |
| `context.widgets[].groupId` | none | |
| `context.widgets[].tags` | none | |
| `context.widgets[].state` | `entity.stateFields` | State of that context entity. Use it when the slice entity is this object. |

### State field

| Eventhesis field | Slice key | Notes |
|---|---|---|
| `widgets[].state[].name` | `fields[].name` | PascalCase. Keep it. |
| `widgets[].state[].type` | `fields[].type` | Map the types below. Anything else is filled in by hand. |
| `widgets[].state[].description` | `description` | Optional. |
| `widgets[].state[].order` | none | Field order. Command and event fields keep this order. There is no slice key for it. |
| `widgets[].state[].required` | `fields[].required` | Omit `required` when this is true. Set `required` false when this is false. |
| `widgets[].state[].enumId` | none | Points at `context.enumerations`. No slice type for an enum. |
| `widgets[].state[].defaultValue` | none | Enforce it in `Handle` or the projection. Not a slice key. |
| `context.widgets[].state[].name` | `fields[].name` | Same as `widgets[].state[].name`. |
| `context.widgets[].state[].type` | `fields[].type` | Same mapping. |
| `context.widgets[].state[].description` | `description` | Optional. |
| `context.widgets[].state[].order` | none | Field order. There is no slice key for it. |
| `context.widgets[].state[].required` | `fields[].required` | Same rule. |
| `context.widgets[].state[].nullable` | `fields[].required` | Same rule. |
| `context.widgets[].state[].enumId` | none | Same as on a widget state field. |

| State `type` value | Slice `type` |
|---|---|
| string | `string` |
| long | `long` |
| integer | `int` |
| decimal | `decimal` |
| boolean | `bool` |
| guid | `Guid` |
| date | `DateTime` | Assumption to confirm: treat `date` as `DateTime`. |
| enum | none. Choose a slice type, usually `string`, and check the enumeration in the handler. |
| entityRef:ent_money | none. Ask how the value object is stored. |
| array | none. |
| object | none. |
| dictionary | none. |

### View widget

| Eventhesis field | Slice key | Notes |
|---|---|---|
| `widgets[].events` | see below | Event ids the view folds. If this slice does not define that event, do not add a second event record. The projection still handles it. |
| `widgets[].state` | `views[].fields` | |
| `widgets[].template` | none | Layout hint. |
| `widgets[].dataSource` | none | No slice key. |
| `widgets[].requiredPermissions` | none | See the projection skill if the view is authorized. |
| `widgets[].ruleSetIds` | none | Not view fields. |
| `widgets[].sliceId` | none | |

`removedOn` is not in these payloads. Add it by hand when a view row is deleted by an event.

### GWT widget

| Eventhesis field | Slice key | Notes |
|---|---|---|
| `widgets[].givenEvents` | `gwt[].given` | Event ids. Translate each id to the event `name`. You write the test method name. |
| `widgets[].whenCommandId` | `gwt[].when` | Command id. Translate to the command `name`. |
| `widgets[].thenEvents` | `gwt[].then` | Event ids, translated to event names. |
| `widgets[].thenErrorId` | `gwt[].then` | The error widget. The slice entry is `throws DomainException` unless the payload names another exception. These payloads do not name a .NET exception. |
| `widgets[].ruleSetIds` | `entity.rules` | Rules for the case. |
| `widgets[].sliceId` | none | |
| `gwtWidgets[].givenEvents` | `gwt[].given` | Same as the widget. |
| `gwtWidgets[].whenCommandId` | `gwt[].when` | Same as the widget. |
| `gwtWidgets[].thenEvents` | `gwt[].then` | Same as the widget. |
| `gwtWidgets[].thenErrorId` | `gwt[].then` | Same as the widget. |
| `gwtWidgets[].ruleSetIds` | `entity.rules` | Same as the widget. |
| `gwtWidgets[].sliceId` | none | |
| `gwtWidgets[].id` | none | |
| `gwtWidgets[].type` | none | `gwt` in this payload. |
| `gwtWidgets[].name` | none | Scenario title. Not the test method name. You choose `gwt[].name`. |
| `gwtWidgets[].description` | `description` | Optional. |

### Other widgets

| Eventhesis field | Slice key | Notes |
|---|---|---|
| `widgets[].screenRole` | none | |
| `widgets[].route` | none | HTTP routes come from the command name. See the ASP.NET skill. |
| `widgets[].layout` | none | |
| `widgets[].figmaUrl` | none | Placeholder link from the example model. |
| `widgets[].viewIds` | `views` | View ids a screen shows. |
| `widgets[].permissions` | none | On the role widget. |
| `widgets[].level` | none | On the role widget. |
| `widgets[].errorCode` | none | Not a slice key. The message can become the `DomainException` text. |
| `widgets[].severity` | none | |
| `widgets[].externalRole` | none | |
| `widgets[].externalKind` | none | |
| `widgets[].location` | none | |
| `widgets[].format` | none | |
| `widgets[].question` | none | Open question text. Do not implement it as a command. |

### Context, checklist, and guidance

| Eventhesis field | Slice key | Notes |
|---|---|---|
| `context.widgets` | see below | Entity cards the slice can read. |
| `context.widgets[].id` | none | |
| `context.widgets[].type` | none | `entity` in these payloads. |
| `context.widgets[].name` | none | PascalCase candidate for the entity name. You confirm it. |
| `context.widgets[].description` | `description` | Optional. |
| `context.widgets[].complexityScore` | none | |
| `context.widgets[].dateCreated` | none | |
| `context.widgets[].lastUpdated` | none | |
| `context.widgets[].width` | none | |
| `context.widgets[].height` | none | |
| `context.ruleSets` | `entity.rules` | |
| `context.ruleSets[].id` | none | |
| `context.ruleSets[].name` | none | |
| `context.ruleSets[].description` | none | |
| `context.ruleSets[].rules` | `entity.rules` | |
| `context.ruleSets[].rules[].id` | none | |
| `context.ruleSets[].rules[].text` | `entity.rules` | One string per rule. |
| `context.ruleSets[].rules[].order` | none | Keep this order when you copy `text`. |
| `context.enumerations` | none | No slice key. Use them when you choose a type for an `enum` field. |
| `context.enumerations[].id` | none | |
| `context.enumerations[].name` | none | |
| `context.enumerations[].description` | none | |
| `context.enumerations[].underlying` | none | `string` or `number` in these payloads. |
| `context.enumerations[].values` | none | |
| `context.enumerations[].values[].key` | none | |
| `context.enumerations[].values[].label` | none | |
| `context.enumerations[].values[].description` | none | |
| `context.enumerations[].values[].deprecated` | none | Skip a deprecated value when you enforce the set. |
| `buildGuidance[].step` | none | |
| `buildGuidance[].title` | none | |
| `buildGuidance[].instruction` | none | Do not copy this text. |
| `buildChecklist.screens` | none | |
| `buildChecklist.screens[].id` | none | |
| `buildChecklist.screens[].name` | none | |
| `buildChecklist.screens[].role` | none | |
| `buildChecklist.screens[].route` | none | |
| `buildChecklist.screens[].figmaUrl` | none | Placeholder link. |
| `buildChecklist.screens[].command` | none | `{id, name}` or null. |
| `buildChecklist.screens[].command.id` | none | |
| `buildChecklist.screens[].command.name` | none | |
| `buildChecklist.screens[].views` | none | |
| `buildChecklist.screens[].views[].id` | none | |
| `buildChecklist.screens[].views[].name` | none | |
| `buildChecklist.apiOnlyNote` | none | Null in both fixtures. |
| `buildChecklist.commands` | none | `{id, name}` summaries. |
| `buildChecklist.commands[].id` | none | |
| `buildChecklist.commands[].name` | none | |
| `buildChecklist.views` | none | |
| `buildChecklist.views[].id` | none | |
| `buildChecklist.views[].name` | none | |
| `buildChecklist.scenarios` | none | |
| `buildChecklist.scenarios[].id` | none | |
| `buildChecklist.scenarios[].name` | none | |
| `buildChecklist.errors` | none | |
| `buildChecklist.errors[].id` | none | |
| `buildChecklist.errors[].name` | none | |
| `buildChecklist.openQuestions` | none | |
| `buildChecklist.openQuestions[].id` | none | |
| `buildChecklist.openQuestions[].name` | none | |

Query tags (`queries`, `Tag.Create`) are not in these payloads. A `dcb` slice needs them from you. Ask when the export does not name tags.

Keep event names stable when you hand-write events. Additive JSON
keeps the same `SchemaVersion`. A breaking shape change keeps the event
name and bumps the integer. See [Event schema versioning](EVENT_SCHEMA_VERSIONING.md).

Academy (`demos/LawnDart.Demo.Academy`) is a reference InMemory host with
optional SQL and HTTP commands via `MapLawnDartCommands`.
