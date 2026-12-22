package org.youdatax.controlp.transfer.processor;

import static org.eclipse.edc.statemachine.retry.processor.Process.futureResult;
import static org.eclipse.edc.statemachine.retry.processor.Process.result;

import java.util.concurrent.CompletableFuture;

import org.eclipse.edc.connector.controlplane.asset.spi.index.DataAddressResolver;
import org.eclipse.edc.connector.controlplane.policy.spi.store.PolicyArchive;
import org.eclipse.edc.connector.controlplane.services.spi.protocol.ProtocolRemoteMessageDispatcher;
import org.eclipse.edc.connector.controlplane.transfer.spi.flow.DataFlowController;
import org.eclipse.edc.connector.controlplane.transfer.spi.observe.TransferProcessObservable;
import org.eclipse.edc.connector.controlplane.transfer.spi.observe.TransferProcessStartedData;
import org.eclipse.edc.connector.controlplane.transfer.spi.store.TransferProcessStore;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.DataAddressStore;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.TransferProcess;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.protocol.TransferStartMessage;
import org.eclipse.edc.spi.monitor.Monitor;
import org.eclipse.edc.spi.response.StatusResult;
import org.eclipse.edc.spi.result.StoreResult;
import org.eclipse.edc.statemachine.retry.EntityRetryProcessFactory;

import io.opentelemetry.instrumentation.annotations.WithSpan;

public class ProviderTransferProcessor extends AbstractTransferProcessor{
	
    private final PolicyArchive policyArchive;
    private final EntityRetryProcessFactory entityRetryProcessFactory;    
    private final DataFlowController dataFlowController;    
    private final TransferProcessObservable observable;   
    private final DataAddressResolver addressResolver;    
    private final TransferProcessStore store;    
    private final DataAddressStore dataAddressStore;   
    private final Monitor monitor;
    
	public ProviderTransferProcessor(PolicyArchive policyArchive, EntityRetryProcessFactory entityRetryProcessFactory, 
			DataFlowController dataFlowController, TransferProcessObservable observable, DataAddressResolver addressResolver,
			TransferProcessStore store, DataAddressStore dataAddressStore, ProtocolRemoteMessageDispatcher messageDispatcher, Monitor monitor) {
		
		super(observable, policyArchive, entityRetryProcessFactory, dataFlowController, store, dataAddressStore, messageDispatcher, monitor);
		
		this.policyArchive = policyArchive;		
        this.entityRetryProcessFactory = entityRetryProcessFactory;       
        this.dataFlowController = dataFlowController;       
        this.observable = observable;          
        this.addressResolver = addressResolver;        
        this.store = store;        
        this.dataAddressStore = dataAddressStore;        
        this.monitor = monitor;        
	}

    public CompletableFuture<StatusResult<Void>> processProviderInitial(TransferProcess process) {
        var contractId = process.getContractId();
        var policy = policyArchive.findPolicyForContract(contractId);

        if (policy == null) {
            var message = "Policy not found for contract: " + contractId;
            transitionToTerminated(process, message);
            return CompletableFuture.completedFuture(StatusResult.fatalError(message));
        }

        eventuallySetContentDataAddress(process);

        return entityRetryProcessFactory.retryProcessor(process)
                .doProcess(result("start data flow", (t, ignored) -> dataFlowController.start(process, policy)))
                .doProcess(result("eventually store data address", (t, response) -> {
                    process.setDataPlaneId(response.getDataPlaneId());
                    if (response.isAsync()) {
                        process.transitionStartupRequested();
                    } else {
                        process.transitionStarting();

                        var dataPlaneDataAddress = response.getDataAddress();
                        if (dataPlaneDataAddress != null) {
                            process.setDataAddressOwner();
                            return dataAddressStore.store(dataPlaneDataAddress, process).flatMap(StatusResult::from);
                        }
                    }

                    return StatusResult.success();
                }))
                .onSuccess((t, response) -> update(t))
                .onFailure((t, throwable) -> transitionToInitial(t))
                .onFinalFailure((t, throwable) -> transitionToTerminating(t, throwable.getMessage(), throwable))
                .execute();

    }	
    
    public CompletableFuture<StatusResult<Void>> processStartupRequested(TransferProcess process) {
        return entityRetryProcessFactory.retryProcessor(process)
                .doProcess(result("Notify started to data plane " + process.getCounterPartyAddress(), (t, r) ->
                        dataFlowController.started(process))
                )
                .onSuccess((t, c) -> transitionToStarted(t))
                .onFailure((t, throwable) -> transitionToStartupRequested(t))
                .onFinalFailure((t, throwable) -> transitionToTerminating(t, throwable.getMessage(), throwable))
                .execute();
    }


    public CompletableFuture<StatusResult<Void>> processStarting(TransferProcess process) {
        return entityRetryProcessFactory.retryProcessor(process)
                .doProcess(futureResult("Dispatch TransferRequestMessage to: " + process.getCounterPartyAddress(), (t, ignored) -> {
                    var dataAddress = dataAddressStore.resolve(process).orElse(f -> null);
                    var messageBuilder = TransferStartMessage.Builder.newInstance().dataAddress(dataAddress);
                    return dispatch(messageBuilder, t, Object.class);
                }))
                .onSuccess((t, ignored) -> {
                    t.transitionStarted();
                    update(t);
                    observable.invokeForEach(l -> l.started(t, TransferProcessStartedData.Builder.newInstance().build()));
                })
                .onFailure((t, throwable) -> transitionToStarting(t))
                .onFinalFailure((t, throwable) -> transitionToTerminating(t, throwable.getMessage(), throwable))
                .execute();
    }    
    
    /**
     * this is to support the legacy data plane signaling, it will be deleted when the legacy protocol will be dismissed
     *
     * @deprecated can be deleted as soon as the legacy data plane signaling protocol is dismissed.
     */
    @Deprecated(since = "0.16.0")
    private void eventuallySetContentDataAddress(TransferProcess process) {
        var assetId = process.getAssetId();
        var dataAddress = addressResolver.resolveForAsset(assetId);
        if (dataAddress != null) {
            process.setContentDataAddress(dataAddress);
        }
    }    
 
//    private void transitionToInitial(TransferProcess process) {
//        process.transitionInitial();
//        update(process);
//    }   
    
    private void transitionToStarting(TransferProcess transferProcess) {
        transferProcess.transitionStarting();
        update(transferProcess);
    }

    private void transitionToStarted(TransferProcess transferProcess) {
        transferProcess.transitionStarted();
        update(transferProcess);
        var transferStartedData = TransferProcessStartedData.Builder.newInstance()
                .dataAddress(transferProcess.getContentDataAddress())
                .build();
        observable.invokeForEach(l -> l.started(transferProcess, transferStartedData));
    }

    private void transitionToStartupRequested(TransferProcess transferProcess) {
        transferProcess.transitionStartupRequested();
        update(transferProcess);
    }    

    private void transitionToTerminating(TransferProcess process, String message, Throwable... errors) {
        monitor.warning(message, errors);
        process.transitionTerminating(message);
        update(process);
    }    
    
//    private void transitionToTerminated(TransferProcess process, Throwable throwable) {
//        transitionToTerminated(process, throwable.getMessage());
//    }

//    private void transitionToTerminated(TransferProcess process, String message) {
//        process.setErrorDetail(message);
//        monitor.warning(message);
//        transitionToTerminated(process);
//    }

//    private void transitionToTerminated(TransferProcess process) {
//        process.transitionTerminated();
//        update(process).compose(i -> dataAddressStore.remove(process))
//                .onSuccess(i -> observable.invokeForEach(l -> l.terminated(process)));
//    }   
    
//    private StoreResult<Void> update(TransferProcess entity) {
//        return store.save(entity)
//                .onSuccess(ignored -> {
//                    var error = entity.getErrorDetail() == null ? "" : ". errorDetail: " + entity.getErrorDetail();
//
//                    monitor.debug(() -> "%s %s is now in state %s%s"
//                            .formatted(entity.getClass().getSimpleName(),
//                                    entity.getId(), entity.stateAsString(), error));
//                });
//    }    
}
