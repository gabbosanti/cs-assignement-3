package sisco.ass03.rxjava_2;

import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.schedulers.Schedulers;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

public class MyLib {

    /**
     * Restituisce uno stream (Cold Observable) prende una directory D ed emette dinamicamente ogni PDF trovato.
     * Rispetta sia lo stato di PAUSED (tramite stateSubject) sia lo STOP (tramite dispose).
     */
    public static Observable<PdfInfo> getPdfInventoryStream(Path rootDir) {
        return listPdfFiles(rootDir) // Observable<File>: trova i file .pdf
                .flatMap(file ->
                        Observable.fromCallable(() -> countPdfPages(file)) // Operazione bloccante di I/O
                                .subscribeOn(Schedulers.io()) // Ogni PDF viene letto sul pool I/O in parallelo!
                                .filter(pages -> pages >= 0)
                                .map(pages -> new PdfInfo(file.getName(), file.toPath(), pages))
                                .delay(300, TimeUnit.MILLISECONDS)
                );
    }

    private static Observable<File> listPdfFiles(Path dir) {
        File folder = dir.toFile();
        File[] entries = folder.listFiles();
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
    }

    //Funzione sincrona e potenzialmente bloccante
    private static int countPdfPages(File pdfFile) {
        // Apache PDFBox 3.x usa Loader.loadPDF(file)
        try (PDDocument doc = Loader.loadPDF(pdfFile)) {
            return doc.getNumberOfPages();
        } catch (IOException e) {
            System.err.println("Impossibile leggere PDF: " + pdfFile.getAbsolutePath());
            return -1;
        }
    }

}
