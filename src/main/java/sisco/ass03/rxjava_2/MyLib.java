package sisco.ass03.rxjava_2;

import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.schedulers.Schedulers;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;

import java.io.File;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

public class MyLib {

    // Numero massimo di PDF letti contemporaneamente
    private static final int MAX_CONCURRENT_READS = 4;

    /**
     * Cold Observable: a ogni subscribe scandisce la directory D ed emette ogni PDF appena è stato letto.
     * Lo STOP si ottiene con la dispose della sottoscrizione.
     */
    public static Observable<PdfInfo> getPdfInventoryStream(Path rootDir) {
        return listPdfFiles(rootDir) // Observable<File>: trova i file .pdf
                .subscribeOn(Schedulers.io()) // Anche la visita delle cartelle è I/O bloccante
                .flatMap(file ->
                        Observable.fromCallable(() -> countPdfPages(file)) // Operazione bloccante di I/O
                                .subscribeOn(Schedulers.io()) // I PDF vengono letti in parallelo sul pool I/O
                                .filter(pages -> pages >= 0)
                                .map(pages -> new PdfInfo(file.getName(), file.toPath(), pages)),
                        MAX_CONCURRENT_READS
                );
    }

    /**
     * Come sopra, ma emette solo quando lo stato è RUNNING e con almeno intervalMillis tra un PDF e l'altro.
     * La pausa sospende l'emissione: le letture proseguono e i risultati restano in coda fino al resume.
     *
     * @param state stream che, alla subscribe, deve emettere subito lo stato corrente (es. BehaviorSubject)
     */
    public static Observable<PdfInfo> getPdfInventoryStream(Path rootDir, Observable<AppState> state, long intervalMillis) {
        // concatMap tratta un PDF alla volta: con flatMap i delay scorrerebbero tutti in parallelo.
        // L'attesa del RUNNING sta nello stesso concatMap, altrimenti al resume i PDF uscirebbero tutti insieme.
        return getPdfInventoryStream(rootDir)
                .concatMap(pdf -> Observable.just(pdf)
                        .delay(intervalMillis, TimeUnit.MILLISECONDS)
                        .flatMapSingle(p -> state
                                .filter(s -> s == AppState.RUNNING)
                                .firstOrError()
                                .map(s -> p)));
    }

    private static Observable<File> listPdfFiles(Path dir) {
        // defer: listFiles() viene eseguita alla subscribe, non alla costruzione dello stream
        return Observable.defer(() -> {
            File[] entries = dir.toFile().listFiles();
            if (entries == null) {
                return Observable.empty();
            }

            return Observable.fromArray(entries)
                    .flatMap(entry -> {
                        if (entry.isDirectory()) {
                            // Ricorsione reattiva: una sottocartella diventa un nuovo Observable<File>
                            return listPdfFiles(entry.toPath());
                        } else if (entry.getName().toLowerCase().endsWith(".pdf")) {
                            return Observable.just(entry);
                        } else {
                            return Observable.empty();
                        }
                    });
        });
    }

    //Funzione sincrona e potenzialmente bloccante
    private static int countPdfPages(File pdfFile) {
        // Apache PDFBox 3.x usa Loader.loadPDF(file)
        try (PDDocument doc = Loader.loadPDF(pdfFile)) {
            return doc.getNumberOfPages();
        } catch (Exception e) { // anche RuntimeException: un PDF corrotto non deve terminare la scansione
            // Con lo stop la dispose interrompe il thread: in quel caso non è un errore del PDF
            if (!Thread.currentThread().isInterrupted()) {
                System.err.println("Impossibile leggere PDF: " + pdfFile.getAbsolutePath());
            }
            return -1;
        }
    }

}
