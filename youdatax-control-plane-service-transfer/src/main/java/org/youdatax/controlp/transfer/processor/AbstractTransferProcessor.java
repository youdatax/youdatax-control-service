package org.youdatax.controlp.transfer.processor;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.eclipse.edc.connector.controlplane.transfer.spi.types.TransferProcess.Type.PROVIDER;
import static org.eclipse.edc.connector.controlplane.transfer.spi.types.TransferProcessStates.RESUMING;
import static org.eclipse.edc.statemachine.retry.processor.Process.futureResult;
import static org.eclipse.edc.statemachine.retry.processor.Process.result;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import org.eclipse.edc.connector.controlplane.policy.spi.store.PolicyArchive;
import org.eclipse.edc.connector.controlplane.services.spi.protocol.ProtocolRemoteMessageDispatcher;
import org.eclipse.edc.connector.controlplane.transfer.spi.flow.DataFlowController;
import org.eclipse.edc.connector.controlplane.transfer.spi.observe.TransferProcessObservable;
import org.eclipse.edc.connector.controlplane.transfer.spi.observe.TransferProcessStartedData;
import org.eclipse.edc.connector.controlplane.transfer.spi.store.TransferProcessStore;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.DataAddressStore;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.DataFlowResponse;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.TransferProcess;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.TransferProcessStates;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.protocol.TransferProcessAck;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.protocol.TransferRemoteMessage;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.protocol.TransferStartMessage;
import org.eclipse.edc.spi.monitor.Monitor;
import org.eclipse.edc.spi.response.StatusResult;
import org.eclipse.edc.spi.result.StoreResult;
import org.eclipse.edc.spi.types.domain.DataAddress;
import org.eclipse.edc.statemachine.retry.EntityRetryProcessFactory;

public class AbstractTransferProcessor {

    private final EntityRetryProcessFactory entityRetryProcessFactory;	
    private final TransferProcessObservable observable;	
    private final PolicyArchive policyArchive; 
    private final DataFlowController dataFlowController;  
    private final TransferProcessStore store;
    private final DataAddressStore dataAddressStore;    
    private final ProtocolRemoteMessageDispatcher messageDispatcher;    
    private final Monitor monitor;	

    public AbstractTransferProcessor(TransferProcessObservable observable, PolicyArchive policyArchive,EntityRetryProcessFactory entityRetryProcessFactory,
    		DataFlowController dataFlowController, TransferProcessStore store, DataAddressStore dataAddressStore,
    		ProtocolRemoteMessageDispatcher messageDispatcher, Monitor monitor) {
    	
        this.observable = observable;     
        this.policyArchive = policyArchive;    
        this.entityRetryProcessFactory = entityRetryProcessFactory; 
        this.dataFlowController = dataFlowController;   
        this.store = store;   
        this.dataAddressStore = dataAddressStore;     
        this.messageDispatcher = messageDispatcher;       
        this.monitor = monitor;           
    }
    
//    public CompletableFuture<StatusResult<Void>> processResuming(TransferProcess process) {
//        return entityRetryProcessFactory.retryProcessor(process)
//                .doProcess(result("Resume DataFlow", (t, c) -> {
//                    if (t.getState() == TransferProcessStates.RESUMING.code()) {
//                        return dataFlowController.resume(process).map(DataFlowResponse::getDataAddress);
//                    }
//
//                    return StatusResult.success(null);
//                }))
//                .doProcess(result("Eventually store data address", (t, dataAddress) -> {
//                    if (dataAddress != null) {
//                        return dataAddressStore.store(dataAddress, t).flatMap(StatusResult::from).map(it -> dataAddress);
//                    } else {
//                        return StatusResult.success(null);
//                    }
//                }))
//                .doProcess(futureResult("Dispatch TransferStartMessage to " + process.getCounterPartyAddress(),
//                        (t, dataAddress) -> {
//                            if (t.getState() == RESUMING.code() && !t.isDataAddressOwner()) {
//                                return completedFuture(StatusResult.success(null));
//                            }
//
//                            var messageBuilder = TransferStartMessage.Builder.newInstance()
//                                    .dataAddress(t.isDataAddressOwner() ? dataAddress : null);
//                            return dispatch(messageBuilder, t, Object.class);
//                        })
//                )
//                .onSuccess((t, content) -> {
//                    if (t.getState() == RESUMING.code()) {
//                        transitionToStarted(t);
//                    } else {
//                        t.transitionResumed();
//                        update(t);
//                        observable.invokeForEach(l -> l.resumed(t));
//                    }
//                })
//                .onFailure((t, throwable) -> {
//                    if (t.getState() == RESUMING.code()) {
//                        t.transitionResuming();
//                    } else {
//                        t.transitionResumingRequested();
//                    }
//                    t.setErrorDetail(throwable.getMessage());
//                    update(t);
//                })
//                .onFinalFailure((t, throwable) -> transitionToTerminating(t, throwable.getMessage(), throwable))
//                .execute();
//    }
    public CompletableFuture<StatusResult<Void>> processResuming(TransferProcess process) {
        return entityRetryProcessFactory.retryProcessor(process)
                .doProcess(result("Resume DataFlow", (t, c) -> {
                    if (t.getState() == TransferProcessStates.RESUMING.code()) {
                        return dataFlowController.resume(process).map(DataFlowResponse::getDataAddress);
                    }

                    return StatusResult.success(null);
                }))
                .doProcess(result("Eventually store data address", (t, dataAddress) -> {
                    if (dataAddress != null) {
                        return dataAddressStore.store(dataAddress, t).flatMap(StatusResult::from).map(it -> dataAddress);
                    } else {
                        return StatusResult.success(null);
                    }
                }))
                .doProcess(futureResult("Dispatch TransferStartMessage to " + process.getCounterPartyAddress(),
                        (t, dataAddress) -> {
                            if (t.getState() == RESUMING.code() && !t.isDataAddressOwner()) {
                                return completedFuture(StatusResult.success(null));
                            }else {

                            var messageBuilder = TransferStartMessage.Builder.newInstance()
                                    .dataAddress(t.isDataAddressOwner() ? (DataAddress) dataAddress : null);
                            return dispatch(messageBuilder, t, Object.class);
                            }
                        })
                )
                .onSuccess((t, content) -> {
                    if (t.getState() == RESUMING.code()) {
                        transitionToStarted(t);
                    } else {
                        t.transitionResumed();
                        update(t);
                        observable.invokeForEach(l -> l.resumed(t));
                    }
                })
                .onFailure((t, throwable) -> {
                    if (t.getState() == RESUMING.code()) {
                        t.transitionResuming();
                    } else {
                        t.transitionResumingRequested();
                    }
                    t.setErrorDetail(throwable.getMessage());
                    update(t);
                })
                .onFinalFailure((t, throwable) -> transitionToTerminating(t, throwable.getMessage(), throwable))
                .execute();
    }    
 
    protected <T, M extends TransferRemoteMessage, B extends TransferRemoteMessage.Builder<M, B>> CompletableFuture<StatusResult<T>> dispatch(B messageBuilder, TransferProcess process, Class<T> responseType) {

        var contractPolicy = policyArchive.findPolicyForContract(process.getContractId());

        messageBuilder.protocol(process.getProtocol())
                .counterPartyAddress(process.getCounterPartyAddress())
                .processId(Optional.ofNullable(process.getCorrelationId()).orElse(process.getId()))
                .policy(contractPolicy);

        if (process.lastSentProtocolMessage() != null) {
            messageBuilder.id(process.lastSentProtocolMessage());
        }

        if (process.getType() == PROVIDER) {
            messageBuilder.consumerPid(process.getCorrelationId())
                    .providerPid(process.getId())
                    .counterPartyId(contractPolicy.getAssignee());
        } else {
            messageBuilder.consumerPid(process.getId())
                    .providerPid(process.getCorrelationId())
                    .counterPartyId(contractPolicy.getAssigner());
        }

        var message = messageBuilder.build();

        process.lastSentProtocolMessage(message.getId());

        return messageDispatcher.dispatch(process.getParticipantContextId(), responseType, message);
    }

    protected void transitionToInitial(TransferProcess process) {
        process.transitionInitial();
        update(process);
    }

    private void transitionToRequesting(TransferProcess process) {
        process.transitionRequesting();
        update(process);
    }

    private void transitionToRequested(TransferProcess transferProcess, TransferProcessAck ack) {
        transferProcess.transitionRequested();
        transferProcess.setCorrelationId(ack.getProviderPid());
        update(transferProcess);
        observable.invokeForEach(l -> l.requested(transferProcess));
    }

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
    


    private void transitionToTerminating(TransferProcess process, String message, Throwable... errors) {
        monitor.warning(message, errors);
        process.transitionTerminating(message);
        update(process);
    }    
    
//    private void transitionToTerminated(TransferProcess process, Throwable throwable) {
//        transitionToTerminated(process, throwable.getMessage());
//    }

    protected void transitionToTerminated(TransferProcess process, String message) {
        process.setErrorDetail(message);
        monitor.warning(message);
        transitionToTerminated(process);
    }

    protected void transitionToTerminated(TransferProcess process) {
        process.transitionTerminated();
        update(process).compose(i -> dataAddressStore.remove(process))
                .onSuccess(i -> observable.invokeForEach(l -> l.terminated(process)));
    }   
    
    protected StoreResult<Void> update(TransferProcess entity) {
        return store.save(entity)
                .onSuccess(ignored -> {
                    var error = entity.getErrorDetail() == null ? "" : ". errorDetail: " + entity.getErrorDetail();

                    monitor.debug(() -> "%s %s is now in state %s%s"
                            .formatted(entity.getClass().getSimpleName(),
                                    entity.getId(), entity.stateAsString(), error));
                });
    }    	
}
