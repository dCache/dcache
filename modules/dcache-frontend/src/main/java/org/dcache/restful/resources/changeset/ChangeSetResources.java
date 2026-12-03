package org.dcache.restful.resources.changeset;

import static org.dcache.restful.providers.SuccessfulResponse.successfulResponse;

import diskCacheV111.poolManager.PoolSelectionUnit;
import diskCacheV111.poolManager.PoolSelectionUnit.SelectionPool;
import dmg.cells.nucleus.CellPath;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import jakarta.ws.rs.BadRequestException;
import jakarta.ws.rs.ClientErrorException;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.util.ArrayList;
import java.util.List;
import org.dcache.auth.Subjects;
import org.dcache.poolmanager.Partition;
import org.dcache.poolmanager.PoolMonitor;
import org.dcache.restful.util.RequestUser;
import org.dcache.restful.util.changeset.ChangeSetOperations;
import org.dcache.restful.util.changeset.ChangeSetStore;
import org.dcache.restful.util.selection.PsuAdminCommands;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;
import org.springframework.stereotype.Component;

/**
 * <p>RESTful API to prepare, review and apply a set of changes to the pool selection
 * setup and partitions of the PoolManager as one unit.</p>
 */
@Component
@Tag(name = "poolmanager")
@SecurityRequirement(name = "basicAuth")
@Path("/changesets")
public final class ChangeSetResources {

    @Inject
    @Named("change-set-store")
    private ChangeSetStore changeSetStore;

    @Inject
    @Named("psu-admin-commands")
    private PsuAdminCommands psuAdminCommands;

    @Inject
    private PoolMonitor poolMonitor;

    @POST
    @Operation(summary = "Create a draft change set. The operations are checked for valid names "
          + "and values, and partition parameters against the existing partitions; "
          + "everything else is only checked when the change set is applied. "
          + "Requires admin role.")
    @ApiResponses({
          @ApiResponse(responseCode = "201", description = "Created"),
          @ApiResponse(responseCode = "400", description = "Bad Request"),
          @ApiResponse(responseCode = "403", description = "Change set command only accessible to admin users."),
          @ApiResponse(responseCode = "404", description = "Partition not found"),
          @ApiResponse(responseCode = "500", description = "Internal Server Error"),
    })
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public Response createChangeSet(@Parameter(description = "JSON object describing the change set: "
          + "description (String, optional), "
          + "operations (array of operations, required, at least one operation). "
          + "Each operation has an op field naming it (e.g. createPool) and the fields "
          + "of the corresponding endpoint.", required = true) String requestPayload) {

        RequestUser.checkAdmin("Change set command only accessible to admin users.");

        JSONObject changeSet = new JSONObject();
        try {
            JSONObject payload = new JSONObject(requestPayload);
            changeSet.put("status", "DRAFT");
            changeSet.put("description", payload.optString("description", null));
            changeSet.put("createdBy", Subjects.getUserName(RequestUser.getSubject()));
            changeSet.put("createdAt", System.currentTimeMillis());
            changeSet.put("operations", checkedOperations(payload));
        } catch (JSONException e) {
            throw new BadRequestException(e);
        }

        long id = changeSetStore.create(changeSet);
        return Response.status(Response.Status.CREATED)
              .entity(new JSONObject().put("id", id).toString())
              .build();
    }

    @PUT
    @Operation(summary = "Replace the description and operations of a change set, which is a "
          + "draft again afterwards. Possible for drafts and for change sets that failed before "
          + "any command was sent. The operations are checked like on creation. "
          + "Requires admin role.")
    @ApiResponses({
          @ApiResponse(responseCode = "200", description = "OK"),
          @ApiResponse(responseCode = "400", description = "Bad Request"),
          @ApiResponse(responseCode = "403", description = "Change set command only accessible to admin users."),
          @ApiResponse(responseCode = "404", description = "Not Found"),
          @ApiResponse(responseCode = "409", description = "Change set was already applied or is being applied"),
          @ApiResponse(responseCode = "500", description = "Internal Server Error"),
    })
    @Path("/{id : [0-9]+}")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public Response updateChangeSet(
          @Parameter(description = "The change set to be replaced.", required = true)
          @PathParam("id") long id,
          @Parameter(description = "JSON object describing the change set, like on creation.",
                required = true) String requestPayload) {

        RequestUser.checkAdmin("Change set command only accessible to admin users.");

        ChangeSetStore.Stored stored = changeSetStore.read(id)
              .orElseThrow(() -> new NotFoundException("Change set not found: " + id));
        JSONObject changeSet = stored.changeSet();
        String status = changeSet.getString("status");
        // a change set that was claimed by apply may have changed the setup already
        boolean editable = status.equals("DRAFT")
              || (status.equals("FAILED") && !changeSet.has("appliedBy"));
        if (!editable) {
            throw new ClientErrorException("Change set " + id + " is " + status,
                  Response.Status.CONFLICT);
        }

        try {
            JSONObject payload = new JSONObject(requestPayload);
            changeSet.put("status", "DRAFT");
            changeSet.remove("failure");
            changeSet.put("description", payload.optString("description", null));
            changeSet.put("operations", checkedOperations(payload));
            changeSet.put("updatedBy", Subjects.getUserName(RequestUser.getSubject()));
            changeSet.put("updatedAt", System.currentTimeMillis());
        } catch (JSONException e) {
            throw new BadRequestException(e);
        }

        changeSetStore.update(id, changeSet, stored.version());
        return successfulResponse(Response.Status.OK);
    }

    /**
     * Returns the operations of a POST or PUT body after checking each of them.
     */
    private JSONArray checkedOperations(JSONObject payload) {
        JSONArray operations = payload.getJSONArray("operations");
        if (operations.isEmpty()) {
            throw new BadRequestException("A change set needs at least one operation");
        }
        for (int i = 0; i < operations.length(); i++) {
            JSONObject operation = operations.getJSONObject(i);
            ChangeSetOperations.commandsFor(operation);
            if (operation.getString("op").equals("setPartition")) {
                checkPartitionParameters(operation);
            }
        }
        return operations;
    }

    // 'pm set' silently ignores unknown parameters, so check them like PATCH /partitions does
    private void checkPartitionParameters(JSONObject operation) {
        String partition = operation.getString("partition");
        Partition current = poolMonitor.getPartitionManager().getPartitions().get(partition);
        if (current == null) {
            throw new NotFoundException("Partition not found: " + partition);
        }
        for (String key : operation.getJSONObject("properties").keySet()) {
            if (!current.getAllProperties().containsKey(key)) {
                throw new BadRequestException("Unknown parameter for partition "
                      + partition + ": " + key);
            }
        }
    }

    @POST
    @Operation(summary = "Apply a draft change set: send the commands of all operations in "
          + "order to one PoolManager and save its configuration. A change set that removes a "
          + "running pool is rejected before any command is sent. Otherwise stops at the first "
          + "operation that fails; operations before it stay applied. Requires admin role.")
    @ApiResponses({
          @ApiResponse(responseCode = "200", description = "OK"),
          @ApiResponse(responseCode = "400", description = "Bad Request"),
          @ApiResponse(responseCode = "403", description = "Change set command only accessible to admin users."),
          @ApiResponse(responseCode = "404", description = "Not Found"),
          @ApiResponse(responseCode = "409", description = "Change set is not a draft or removes a running pool"),
          @ApiResponse(responseCode = "500", description = "Internal Server Error"),
    })
    @Path("/{id : [0-9]+}/apply")
    @Produces(MediaType.APPLICATION_JSON)
    public Response applyChangeSet(
          @Parameter(description = "The change set to be applied.", required = true)
          @PathParam("id") long id) {

        RequestUser.checkAdmin("Change set command only accessible to admin users.");

        ChangeSetStore.Stored stored = changeSetStore.read(id)
              .orElseThrow(() -> new NotFoundException("Change set not found: " + id));
        JSONObject changeSet = stored.changeSet();
        String status = changeSet.getString("status");
        if (!status.equals("DRAFT")) {
            throw new ClientErrorException("Change set " + id + " is " + status,
                  Response.Status.CONFLICT);
        }

        JSONArray operations = changeSet.getJSONArray("operations");
        List<List<String>> commands = new ArrayList<>();
        for (int i = 0; i < operations.length(); i++) {
            commands.add(ChangeSetOperations.commandsFor(operations.getJSONObject(i)));
        }

        // like DELETE /pools/{pool}, but for the whole change set and before anything is sent
        PoolSelectionUnit psu = poolMonitor.getPoolSelectionUnit();
        for (int i = 0; i < operations.length(); i++) {
            JSONObject operation = operations.getJSONObject(i);
            if (operation.getString("op").equals("removePool")) {
                String pool = operation.getString("pool");
                SelectionPool selectionPool = psu.getPool(pool);
                if (selectionPool != null && selectionPool.isActive()) {
                    String message = "Pool " + pool + " is running; stop it first";
                    changeSet.put("status", "FAILED");
                    changeSet.put("failure",
                          new JSONObject().put("message", message).put("operation", i));
                    changeSetStore.update(id, changeSet, stored.version());
                    throw new ClientErrorException(message, Response.Status.CONFLICT);
                }
            }
        }

        // claim the change set, so that it cannot be applied twice at the same time
        changeSet.put("status", "APPLYING");
        changeSet.put("appliedBy", Subjects.getUserName(RequestUser.getSubject()));
        changeSet.put("appliedAt", System.currentTimeMillis());
        int version = changeSetStore.update(id, changeSet, stored.version());

        int operation = -1;
        try {
            CellPath path = psuAdminCommands.adminBackend();
            for (operation = 0; operation < commands.size(); operation++) {
                for (String command : commands.get(operation)) {
                    String reply = psuAdminCommands.send(path, command);
                    // 'psu set pool' reports an unknown pool in its reply, not as an error
                    if (reply.startsWith("No pools")) {
                        throw new NotFoundException(reply);
                    }
                }
            }
            operation = -1;
            psuAdminCommands.saveAndRespond(path, "Change set " + id + " was applied",
                  Response.Status.OK);
        } catch (RuntimeException e) {
            changeSet.put("status", "FAILED");
            JSONObject failure = new JSONObject().put("message", e.getMessage());
            if (operation >= 0) {
                failure.put("operation", operation);
            }
            changeSet.put("failure", failure);
            changeSetStore.update(id, changeSet, version);
            throw e;
        }

        changeSet.put("status", "APPLIED");
        // applied change sets are numbered separately, so keep the id it was applied as
        changeSet.put("changeSetId", id);
        changeSetStore.applied(id, changeSet, version);
        return successfulResponse(Response.Status.OK);
    }

    @GET
    @Operation(summary = "List all applied change sets, oldest first. Requires admin role.")
    @ApiResponses({
          @ApiResponse(responseCode = "200", description = "OK"),
          @ApiResponse(responseCode = "403", description = "Change set command only accessible to admin users."),
          @ApiResponse(responseCode = "500", description = "Internal Server Error"),
    })
    @Path("/applied")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getAppliedChangeSets() {

        RequestUser.checkAdmin("Change set command only accessible to admin users.");

        return Response.ok(new JSONArray(changeSetStore.getApplied()).toString()).build();
    }

}
