import { Component } from '@angular/core';
import { CommonModule } from '@angular/common';
import { MatSliderModule } from '@angular/material/slider';
import { MatCardModule } from '@angular/material/card';
import { Question } from '../models/question';

@Component({
  selector: 'app-feedback',
  standalone: true,
  imports: [
    CommonModule,
    MatSliderModule,
    MatCardModule
  ],
  templateUrl: './feedback.html',
  styleUrl: './feedback.css'
})
export class FeedbackComponent {
  questions: Question[] = [
    new Question('Miten menee?'),
    new Question('Miten hyvin osaat tämän kurssin sisällön?'),
    new Question('Miten arvioit omaa työtäsi?')
  ];

  onSliderChange(question: Question, value: number): void {
    question.setFeedback(value);
  }
}